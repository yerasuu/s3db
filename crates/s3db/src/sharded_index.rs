//! `ShardedIndex`: [`crate::index::SecondaryIndex`], but the pointer key
//! spreads across `2^prefix_bits` shards instead of all landing under one
//! `{root}/{kind}/` prefix -- S3 (and compatibles) partitions internally by
//! key prefix, and gives more aggregate throughput the more distinct
//! partitions requests actually touch. A single hot index (every write
//! landing under the same lexicographic range) caps out at one partition's
//! throughput no matter how many server instances are calling it in
//! parallel; sharding spreads the same logical index across `2^prefix_bits`
//! independent ranges.
//!
//! Rebalancing (splitting shards as an index grows) is explicit and
//! two-phase, gated by `ShardEpoch`: [`ShardedIndex::begin_rebalance`]
//! doubles `prefix_bits` and remembers the previous layout in
//! `prev_prefix_bits`; [`ShardedIndex::complete_rebalance`] moves every
//! entry to its new shard and then clears it. CAS only protects within one
//! key, never "this logical segment across the two shards it could be
//! under", so uniqueness while both layouts are live rests on an order every
//! participant follows:
//!
//! - **An entry is copied to its new key before its old one is deleted**, so
//!   a claimed segment always exists in at least one layout.
//! - **The copy is provisional until the old key was seen again after it.** A
//!   rebalance first puts a reservation on the new key, which counts for
//!   nothing, and turns it into the entry only if the old key is unchanged
//!   since. A release deletes the old key, then whatever it finds on the new
//!   one, so either the rebalance sees the first delete or its reservation is
//!   gone: one that is slow, fails or dies can't bring a released claim back.
//!   A claim takes the place of a reservation left behind.
//! - **A claim checks the old key first, then creates the new one.** Finding
//!   the old key absent means the segment is free or already moved, and the
//!   create-only write tells those two apart. Writing the new layout also
//!   means nothing refills the old one while it drains.
//! - **A claim only counts once the epoch, read again after the write, still
//!   names the key it wrote.** That is what makes the cached epoch safe to
//!   start from: a claim that landed on an abandoned layout is withdrawn and
//!   retried rather than acknowledged where nobody will look for it. If its
//!   claimant died first, it is a stray: a layout never comes back, so nothing
//!   finds it, and the end of a rebalance and [`ShardedIndex::maybe_rebalance`]
//!   delete those they see.
//! - **A copy names the write it was made from**, which is how a claimant that
//!   withdrew that write learns that it is held all the same. It keeps the name
//!   for good, through later rebalances too: nothing tells when the claimant will
//!   look, and by its value alone it can't be told from a rival's.
//!
//! Reads check new, old, then new again while a rebalance is in flight, so
//! an entry moving between two of those reads is still found. What the new key
//! holds wins: the old one may hold a claim made with an old epoch after the
//! real entry was moved, about to be withdrawn.
//!
//! Claims, releases and rebalances read past the caches
//! ([`Backend::get_uncached`]), since another process may have changed what
//! those hold. [`ShardedIndex::resolve`] doesn't: behind a
//! [`crate::CachedBackend`] it can see a release, a claim or a new layout late
//! by up to its TTL, like any other read.
//!
//! Simplification versus a fully general per-shard epoch: this crate tracks
//! **one** `ShardEpoch` for the whole index, not one per old shard being
//! split. That means a rebalance in flight makes *every* claim and miss check
//! both layouts, not just those of the one shard actually being split -- a
//! real (if usually brief) cost the more general design would avoid.
//! Chosen deliberately for this crate: one epoch record is far simpler to
//! reason about and CAS correctly than a family of them, and a rebalance is
//! expected to be rare and short-lived, not a steady-state operation.

use crate::backend::{
    Backend, Cas, before_removing, creations_ended, delete_marking, is_overtaken, is_permanent, is_unsent,
    is_version_gone,
};
use crate::cipher::{Cipher, CompressionStrategy};
use crate::collection::{Collection, MAX_UPDATE_ATTEMPTS};
use crate::conditional_deletes::ask_conditional_delete;
use crate::doubt::or_look_again;
use crate::error::is_corrupt;
use crate::hashed_copy::clear::{Clear, Layout};
use crate::hashed_copy::rehash::{Rehash, To, hasher_of};
use crate::hashed_copy::{RehashReport, UnhashedClearReport};
use crate::index::Segment;
use crate::index_hash::{COPY, HashedEntry, MARK, split_copy};
use crate::metrics::{MetricsRecorder, escape_label_value};
use crate::nesting::{PAGE_KEYS, ensure_index_listed, index_may_nest, is_witness, may_create, visit_whole};
use crate::payload::{decode, encode, get_cached_record, get_record_or_default, list_all_keys, put_json};
use crate::queued_at::{Look, QueuedAt, before_removing_key};
use crate::record_format::RecordFormat;
use crate::reindex::{Entities, ReindexReport};
use crate::shard::shard_of;
use crate::spool::Wanted;
use crate::txn::sealed_hash;
use anyhow::{Context, Result, anyhow};
use serde::Serialize;
use serde::de::DeserializeOwned;
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// Ceiling on [`ShardEpoch::prefix_bits`] -- `2^20` (~1M) shards is far more
/// than any real deployment's occupancy threshold should ever require, and
/// [`ShardedIndex::occupancy`]'s per-shard `list_prefix` scan (plus
/// [`ShardedIndex::complete_rebalance`]'s own per-shard copy pass) both cost
/// more the more shards there are -- an unbounded doubling driven by noisy
/// occupancy counts would eventually make routine maintenance itself the
/// expensive operation.
const MAX_PREFIX_BITS: u8 = 20;

/// How many times one call starts over because a rebalance began underneath
/// it. Each retry needs another whole rebalance to begin during the call, so
/// running out means the epoch record is misbehaving, not that load is high.
const MAX_EPOCH_CHANGES: u32 = 8;

/// A key directly under the index's prefix, where no layout keeps a claim.
const DELETE_CHECK: &str = ".delete-check.json";

/// How many keys past shard `0` are looked at for signs of a lost epoch record:
/// one request's worth, enough to get past the odd object that isn't a claim.
const LOST_EPOCH_SCAN_KEYS: usize = 1000;

/// Durable rebalance state at `{root}/{kind}/.shard-epoch.json` -- see this
/// module's doc comment for the two-phase protocol it drives.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, serde::Serialize, serde::Deserialize)]
pub(crate) struct ShardEpoch {
    /// See [`crate::RecordFormat`].
    #[serde(default)]
    pub(crate) format: RecordFormat,
    pub epoch: u32,
    pub prefix_bits: u8,
    /// `Some` only while a rebalance is in flight: the layout entries are
    /// still being moved out of, which every claim and read must check too.
    pub prev_prefix_bits: Option<u8>,
}

impl ShardEpoch {
    /// Its bits decide how many shards get listed, up to 2^31 of them if a damaged record
    /// was believed.
    fn is_possible(&self) -> bool {
        self.prefix_bits <= MAX_PREFIX_BITS && self.prev_prefix_bits.is_none_or(|prev| prev < self.prefix_bits)
    }
}

/// Whether `name`, right below the directory of an index, is what a shard's is called.
fn is_shard_name(name: &str) -> bool {
    let width = usize::from(MAX_PREFIX_BITS.div_ceil(4));
    (1..=width).contains(&name.len()) && name.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// The directory, ending in `/`, of `shard` in the index that has its own at `directory`.
fn shard_directory(directory: &str, shard: u32, prefix_bits: u8) -> String {
    let width = prefix_bits.div_ceil(4).max(1) as usize;
    format!("{directory}{shard:0width$x}/")
}

/// Every directory where the index at `directory` keeps claims, as the epoch record `sealed` at
/// `key` has it, those of a rebalance in flight included. `None` if the record isn't one.
pub(crate) fn shard_directories(
    cipher: &Cipher,
    key: &str,
    sealed: &[u8],
    directory: &str,
) -> Option<impl Iterator<Item = String>> {
    let epoch: ShardEpoch = decode(key, &cipher.open(key, sealed).ok()?).ok()?;
    let layouts = [Some(epoch.prefix_bits), epoch.prev_prefix_bits];
    epoch.is_possible().then(|| {
        layouts
            .into_iter()
            .flatten()
            .flat_map(move |bits| (0..1u32 << bits).map(move |shard| shard_directory(directory, shard, bits)))
    })
}

/// Whether a cache in the backend may answer a read.
#[derive(Clone, Copy)]
enum Read {
    Cached,
    Uncached,
}

impl Read {
    async fn get(self, backend: &dyn Backend, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        match self {
            Read::Cached => backend.get(key).await,
            Read::Uncached => backend.get_uncached(key).await,
        }
    }
}

/// Who asks for the epoch, for when the record is missing and the store may not list the
/// claims that would tell why.
#[derive(Clone, Copy)]
enum Asker<'a> {
    /// About to claim this value, or having just done so.
    Claim(&'a str),
    /// Looking for this one.
    Lookup(&'a str),
    /// All that the index has is at stake.
    Index,
    /// Only counts what it is shown.
    Count,
}

/// What an index without an epoch record is.
enum Unrecorded {
    NeverRebalanced,
    /// There are claims that only a rebalance puts where they are.
    RecordLost,
    /// Some may be there that aren't listed.
    Unknown,
}

pub struct ShardedIndex {
    root: String,
    kind: String,
    segment: Segment,
    epoch_cache_ttl: Duration,
    epoch_cache: Mutex<Option<(Instant, ShardEpoch)>>,
    /// When a missing epoch record was last found to mean what it says.
    unsharded_at: Mutex<Option<Instant>>,
}

impl ShardedIndex {
    pub fn new(root: impl Into<String>, kind: impl Into<String>, segment: Segment) -> Self {
        ShardedIndex {
            root: root.into(),
            kind: kind.into(),
            segment,
            epoch_cache_ttl: Duration::from_secs(5),
            epoch_cache: Mutex::new(None),
            unsharded_at: Mutex::new(None),
        }
    }

    /// Where this index keeps its shards and its epoch, ending in `/`. A hashed
    /// index has a directory of its own, so it shares neither with entries
    /// made before it was hashed.
    fn directory(&self) -> String {
        self.segment.directory(&self.root, &self.kind)
    }

    fn epoch_key(&self) -> String {
        format!("{}.shard-epoch.json", self.directory())
    }

    fn shard_prefix(&self, shard: u32, prefix_bits: u8) -> String {
        shard_directory(&self.directory(), shard, prefix_bits)
    }

    /// The directories where the layout of `prefix_bits` keeps the claims.
    pub(crate) fn shards(&self, prefix_bits: u8) -> impl Iterator<Item = String> {
        let directory = self.directory();
        (0..1u32 << prefix_bits).map(move |shard| shard_directory(&directory, shard, prefix_bits))
    }

    fn key_for(&self, raw: &str, prefix_bits: u8) -> Result<String> {
        let name = self.segment.name(&self.root, &self.kind, raw)?;
        // The shard of a hashed entry comes from its hash: taken from the
        // value, as for the other segments, the shard's name would publish
        // some bits of an unkeyed hash of it.
        let placed_by = match self.segment {
            Segment::Hashed(_) => &name,
            Segment::Raw | Segment::Base64 => raw,
        };
        Ok(self.key_named(&name, placed_by, prefix_bits))
    }

    pub(crate) fn key_named(&self, name: &str, placed_by: &str, prefix_bits: u8) -> String {
        let shard = shard_of(placed_by, prefix_bits);
        format!("{}{name}.json", self.shard_prefix(shard, prefix_bits))
    }

    /// [`Self::key_for`] of the entry a listing shows as `name`, which is all
    /// a rebalance has of it.
    fn key_for_listed(&self, name: &str, prefix_bits: u8) -> Result<String> {
        match self.segment {
            Segment::Hashed(_) => Ok(self.key_named(name, name, prefix_bits)),
            Segment::Raw | Segment::Base64 => self.key_for(&self.segment.decode(name)?, prefix_bits),
        }
    }

    /// Every key `raw` can live under in `epoch`, in the order a reader must
    /// try them. The new key comes twice while a rebalance is in flight: an
    /// entry moved after the first look is gone from the old key by the
    /// second, and only looking at the new one again finds it.
    fn lookup_keys(&self, raw: &str, epoch: ShardEpoch) -> Result<Vec<String>> {
        let key = self.key_for(raw, epoch.prefix_bits)?;
        Ok(match self.old_key_for(raw, epoch)? {
            Some(old_key) => vec![key.clone(), old_key, key],
            None => vec![key],
        })
    }

    /// The key a rebalance in flight is moving `raw` out of, if it moves.
    fn old_key_for(&self, raw: &str, epoch: ShardEpoch) -> Result<Option<String>> {
        let Some(prev_bits) = epoch.prev_prefix_bits else {
            return Ok(None);
        };
        let old_key = self.key_for(raw, prev_bits)?;
        Ok((old_key != self.key_for(raw, epoch.prefix_bits)?).then_some(old_key))
    }

    /// The epoch to start an operation from, short-TTL-cached (not
    /// per-request) so a steady stream of `resolve` calls doesn't turn into a
    /// steady stream of extra reads just to check whether a rebalance happens
    /// to be running.
    ///
    /// Possibly stale, so never proof of anything on its own: a caller about
    /// to report a claim, a lookup or a release confirms it against
    /// [`Self::fetch_epoch`] first. A cached epoch that shows a rebalance in
    /// flight isn't used at all, since that state is about to change.
    async fn current_epoch(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        read: Read,
        asker: Asker<'_>,
    ) -> Result<ShardEpoch> {
        if let Some((fetched_at, epoch)) = *self.epoch_cache.lock().unwrap()
            && fetched_at.elapsed() < self.epoch_cache_ttl
            && epoch.prev_prefix_bits.is_none()
        {
            return Ok(epoch);
        }
        self.fetch_epoch(backend, cipher, read, asker).await
    }

    /// The epoch as stored right now, refreshing this handle's cache on the way.
    async fn fetch_epoch(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        read: Read,
        asker: Asker<'_>,
    ) -> Result<ShardEpoch> {
        let (epoch, etag) = self.stored_epoch(backend, cipher, read, asker).await?;
        // Without a record, and not sure of what that means, this holds for one value only.
        let is_known = etag.is_some() || self.unsharded_at.lock().unwrap().is_some();
        *self.epoch_cache.lock().unwrap() = is_known.then(|| (Instant::now(), epoch));
        Ok(epoch)
    }

    /// The epoch record as it is stored, checked.
    async fn read_epoch(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        read: Read,
    ) -> Result<(ShardEpoch, Option<String>)> {
        let key = self.epoch_key();
        let (epoch, etag) = match read {
            Read::Cached => get_cached_record::<ShardEpoch>(backend, &key, cipher).await?,
            Read::Uncached => get_record_or_default::<ShardEpoch>(backend, &key, cipher).await?,
        };
        if !epoch.is_possible() {
            crate::error::fail!(
                Corrupt,
                "{key} holds an impossible shard layout: {} bits, {:?} before",
                epoch.prefix_bits,
                epoch.prev_prefix_bits
            );
        }
        Ok((epoch, etag))
    }

    /// The epoch record and its etag. No record means an index that was never
    /// rebalanced, unless there are claims where only a rebalance puts them:
    /// then it was lost, and going on without it would offer them all again.
    ///
    /// That takes a listing, so it is only looked into once per cache TTL.
    ///
    /// Where the store may not list the claims, what is known of a value comes from reading
    /// each key it could have.
    async fn stored_epoch(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        read: Read,
        asker: Asker<'_>,
    ) -> Result<(ShardEpoch, Option<String>)> {
        let mut found = self.read_epoch(backend, cipher, read).await?;
        if found.1.is_some() {
            *self.unsharded_at.lock().unwrap() = None;
            return Ok(found);
        }
        let checked = *self.unsharded_at.lock().unwrap();
        if checked.is_some_and(|at| at.elapsed() < self.epoch_cache_ttl) {
            return Ok(found);
        }
        let state = self.unrecorded_state(backend, read, asker).await?;
        let is_lost = match (&state, asker) {
            (Unrecorded::NeverRebalanced, _) => false,
            (Unrecorded::RecordLost, _) => true,
            (Unrecorded::Unknown, Asker::Claim(raw) | Asker::Lookup(raw)) => {
                self.is_in_some_shard(backend, read, raw).await?
            }
            (Unrecorded::Unknown, Asker::Index | Asker::Count) => false,
        };
        let is_refused = match (&state, asker) {
            (Unrecorded::Unknown, Asker::Index) => true,
            // One that is there already can be told of, and replaced or released.
            (Unrecorded::Unknown, Asker::Claim(raw)) if !is_lost => {
                read.get(backend, &self.key_for(raw, 0)?).await?.1.is_none()
            }
            _ => false,
        };
        if is_lost || is_refused {
            // The first rebalance may have begun since that read.
            found = self.read_epoch(backend, cipher, Read::Uncached).await?;
        }
        if found.1.is_none() && is_lost {
            crate::error::fail!(
                Corrupt,
                "{} is missing, and there are claims only a rebalanced index has: \
                 without it they can't be found, restore it from a backup",
                self.epoch_key()
            );
        }
        if found.1.is_none() && is_refused {
            crate::error::fail!(
                Refused,
                "{}/{} has no epoch record, and this store, as MinIO does, leaves its claims out of its listings, so \
                 whether it was ever rebalanced can't be told. Delete the object at {:?}, or those at its shards, \
                 such as {:?}, also if they seem to be gone, since what a conditional delete leaves there hides them \
                 too. If the record was lost, restore it from a backup",
                self.root,
                self.kind,
                self.directory().trim_end_matches('/'),
                self.shard_prefix(0, 0).trim_end_matches('/')
            );
        }
        *self.unsharded_at.lock().unwrap() =
            (found.1.is_none() && matches!(state, Unrecorded::NeverRebalanced)).then(Instant::now);
        Ok(found)
    }

    /// Whether any claim lies outside shard `0` of the layout an index starts
    /// with, as far as the store lists them.
    ///
    /// Where [`Backend::hides_nested_keys`], an object at the directory of the index, or of a
    /// shard, keeps the claims below it out of the listing.
    async fn unrecorded_state(&self, backend: &dyn Backend, read: Read, asker: Asker<'_>) -> Result<Unrecorded> {
        let root = self.directory();
        // `/` is the character right before `0`, so everything in `0/` sorts
        // before this and every other shard, `00/` included, after it.
        let after = format!("{root}00");
        let page = backend.list_page(&root, Some(&after), LOST_EPOCH_SCAN_KEYS).await?;
        if page
            .entries
            .iter()
            .any(|(key, _size)| self.is_sharded_claim(key, &root))
        {
            return Ok(Unrecorded::RecordLost);
        }
        let hides_a_shard = page
            .entries
            .iter()
            .any(|(key, _size)| key.strip_prefix(&root).is_some_and(is_shard_name));
        // Anything that is listed there shows that nothing hides the directory itself.
        let is_shown = !page.entries.is_empty() || !backend.list_page(&root, None, 1).await?.entries.is_empty();
        if is_shown && !hides_a_shard {
            return Ok(Unrecorded::NeverRebalanced);
        }
        let may_be_hidden = match (read, asker) {
            // Asking the store takes writing, and whoever only reads may not be allowed to.
            (Read::Cached, _) | (_, Asker::Count) => {
                hides_a_shard || read.get(backend, root.trim_end_matches('/')).await?.1.is_some()
            }
            // Without an answer nothing is known either.
            _ if matches!(backend.hides_nested_keys().await, Ok(false)) => false,
            // An index with no claims yet looks the same as one whose claims are hidden.
            _ => hides_a_shard || !visit_whole(backend, &root, None, |_| Ok(())).await?,
        };
        Ok(if may_be_hidden {
            Unrecorded::Unknown
        } else {
            Unrecorded::NeverRebalanced
        })
    }

    /// Whether there is a claim of `raw` where only a rebalanced layout has it.
    async fn is_in_some_shard(&self, backend: &dyn Backend, read: Read, raw: &str) -> Result<bool> {
        let mut seen = vec![self.key_for(raw, 0)?];
        for bits in 1..=MAX_PREFIX_BITS {
            let key = self.key_for(raw, bits)?;
            if seen.contains(&key) {
                continue;
            }
            if read.get(backend, &key).await?.1.is_some() {
                return Ok(true);
            }
            seen.push(key);
        }
        Ok(false)
    }

    /// Whether `key` is where some rebalanced layout keeps the segment it names:
    /// anything else under the index's prefix says nothing about its layout.
    fn is_sharded_claim(&self, key: &str, root: &str) -> bool {
        let Some((_shard, encoded)) = key.strip_prefix(root).and_then(|rest| rest.split_once('/')) else {
            return false;
        };
        let Some(name) = encoded.strip_suffix(".json") else {
            return false;
        };
        (1..=MAX_PREFIX_BITS).any(|bits| self.key_for_listed(name, bits).is_ok_and(|at| at == key))
    }

    fn epoch_kept_changing(&self) -> anyhow::Error {
        crate::error::ErrorKind::Conflict.tag(anyhow!(
            "{}/{}: the shard layout changed {MAX_EPOCH_CHANGES} times during one call",
            self.root,
            self.kind
        ))
    }

    /// Create-only claim: `true` if `raw` was free and now points at
    /// `value`, `false` if it was already claimed -- same conflict semantics
    /// as [`crate::index::SecondaryIndex::claim_once`], including across a
    /// rebalance (see this module's doc for how).
    ///
    /// Costs one read of the epoch record on top of the write, which is what
    /// lets the claim be trusted whatever the cached epoch said, and one of the
    /// entry when there is one.
    ///
    /// # Errors
    ///
    /// The outcome is unknown: `raw` may or may not be claimed. Resolve it
    /// before deciding anything.
    ///
    /// One of them is [`crate::ErrorKind::Unconfirmed`] if a rebalance moved or dropped what this wrote,
    /// and `raw` is now claimed for an equal value without a sign of who did it. So a value
    /// should name its owner: resolving it then tells.
    ///
    /// Not so for [`crate::ErrorKind::Refused`], which claimed nothing: it would be an entry
    /// that the store may leave out of its listings, see [`crate::SecondaryIndex::put_raw`].
    /// Also in an index without an epoch record whose claims a store that
    /// [hides nested keys](Backend::hides_nested_keys) leaves out because of an object at its
    /// directory, or at that of a shard: whether it was ever rebalanced can't be told.
    /// [`crate::ErrorKind::Corrupt`] if it was, as far as the claims show, and the record is
    /// lost. That is no claim either.
    pub async fn claim_once<T: Serialize>(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        raw: &str,
        value: &T,
    ) -> Result<bool> {
        match self.claim_encoded(backend, cipher, raw, &encode(raw, value)?).await? {
            Claimed::Now | Claimed::Before => Ok(true),
            Claimed::ByAnother => Ok(false),
            Claimed::Unknown => crate::error::fail!(
                Unconfirmed,
                "{}/{}: the value is claimed for what this call asked, and a rebalance left no way to tell whether by it \
                 or by another one",
                self.root,
                self.kind
            ),
        }
    }

    /// [`Self::claim_once`] with the caller's value already serialized.
    async fn claim_encoded(&self, backend: &dyn Backend, cipher: &Cipher, raw: &str, value: &[u8]) -> Result<Claimed> {
        let plain = self.segment.entry(raw.as_bytes(), value.to_vec())?;
        let mut epoch = self
            .current_epoch(backend, cipher, Read::Uncached, Asker::Claim(raw))
            .await?;
        let mut own = OwnWrites {
            value,
            may_nest: index_may_nest(&self.root, &self.kind, ""),
            hashes: Vec::new(),
            taken: false,
        };
        for _ in 0..MAX_EPOCH_CHANGES {
            let key = self.key_for(raw, epoch.prefix_bits)?;
            if let Some(old_key) = self.old_key_for(raw, epoch)?
                && let Some((sealed, _)) = read_uncached(backend, &old_key).await?
                && let Some(held) = open_lenient(cipher, &old_key, sealed)
            {
                let seen = own.tell(&held);
                if seen != Claimed::Before {
                    if own.hashes.is_empty() {
                        return Ok(seen);
                    }
                    // An earlier write of this call may have been moved before the
                    // claim found here reached the old key: refusing it without
                    // looking would leave the segment held by nobody.
                    let moved = find_own_write(backend, cipher, &key, &own).await?;
                    let now = self
                        .fetch_epoch(backend, cipher, Read::Uncached, Asker::Claim(raw))
                        .await?;
                    if now.prefix_bits == epoch.prefix_bits {
                        return Ok(moved.unwrap_or(seen));
                    }
                    epoch = now;
                    continue;
                }
                // This call's own write, which one more rebalance has to move.
                // It doesn't count before it has: somebody who looked at the old
                // key before it got there may have claimed the new one.
                move_entry(backend, cipher, &old_key, &key).await?;
            }
            // Sealed here rather than through `put_json`: the ciphertext, with
            // its random nonce, is the only thing that tells this write apart
            // from another claimant's identical value.
            let sealed = cipher.seal(&key, &plain, CompressionStrategy::None)?;
            // Before the epoch, which then confirms that nothing had moved yet.
            let claimed = match claim_key(backend, cipher, &key, &sealed, &own).await {
                Ok(claimed) => claimed,
                Err(err) => {
                    // It may be there all the same. In the layout in use that is what the caller is
                    // told, but in an abandoned one nobody would look for it.
                    let may_have_landed = !is_permanent(&err) && !is_unsent(&err);
                    if may_have_landed
                        && let Ok(now) = self
                            .fetch_epoch(backend, cipher, Read::Uncached, Asker::Claim(raw))
                            .await
                        && self.key_for(raw, now.prefix_bits)? != key
                    {
                        let _ = withdraw(backend, &key, &sealed).await;
                    }
                    return Err(err);
                }
            };
            let now = match self
                .fetch_epoch(backend, cipher, Read::Uncached, Asker::Claim(raw))
                .await
            {
                Ok(now) => now,
                Err(err) => {
                    // The caller is about to be told this failed, so don't
                    // leave the segment claimed by nobody if it can be helped.
                    if claimed == Claimed::Now {
                        let _ = withdraw(backend, &key, &sealed).await;
                    }
                    return Err(err);
                }
            };
            if self.key_for(raw, now.prefix_bits)? == key {
                return Ok(claimed);
            }
            // The write went to a layout a rebalance has since started
            // emptying, where it excludes nobody.
            if claimed == Claimed::Now {
                own.taken |= !withdraw(backend, &key, &sealed).await?;
                own.hashes.push(sealed_hash(&sealed));
            }
            epoch = now;
        }
        Err(self.epoch_kept_changing())
    }

    /// The entry `raw` currently points at in `epoch`'s layouts.
    async fn find(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        raw: &str,
        epoch: ShardEpoch,
        read: Read,
    ) -> Result<Option<Entry>> {
        let current = self.key_for(raw, epoch.prefix_bits)?;
        let mut on_old_key = None;
        for key in self.lookup_keys(raw, epoch)? {
            let (sealed, Some(etag)) = read.get(backend, &key).await? else {
                continue;
            };
            let claim = match open_entry(cipher, &key, &sealed) {
                Ok(Stored::Reserved) => continue,
                Ok(Stored::Claim(claim)) => Ok(claim),
                Err(error) => Err(error),
            };
            let on_current_key = key == current;
            let entry = Entry {
                key,
                sealed,
                etag,
                claim,
            };
            if on_current_key {
                return Ok(Some(entry));
            }
            on_old_key = Some(entry);
        }
        Ok(on_old_key)
    }

    /// The plaintext `raw` currently points at in `epoch`'s layouts.
    async fn stored(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        raw: &str,
        epoch: ShardEpoch,
    ) -> Result<Option<Vec<u8>>> {
        let entry = self.find(backend, cipher, raw, epoch, Read::Uncached).await?;
        Ok(entry.map(|entry| entry.claim.map_or(entry.sealed, |claim| claim.value)))
    }

    /// Resolves `raw` in whichever layout holds it. Costs one read of the epoch
    /// record on top of the entry's: neither a miss nor a hit counts until it
    /// confirms that the right layout was searched. On an abandoned one, what
    /// is found can be a claim that is about to be refused.
    ///
    /// # Errors
    ///
    /// Among others [`crate::ErrorKind::Corrupt`] when the index was rebalanced and its epoch
    /// record is lost. Where [`Backend::hides_nested_keys`], as on MinIO, and an object at its
    /// directory keeps all claims out of the listings, that is only found out for a `raw` that is
    /// claimed, and not at all if that object was itself deleted and left a marker, see
    /// [`crate::delete_object_cas`].
    pub async fn resolve<T: DeserializeOwned + Default>(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        raw: &str,
    ) -> Result<(Option<T>, Option<String>)> {
        self.resolve_through(backend, cipher, raw, Read::Cached).await
    }

    async fn resolve_through<T: DeserializeOwned + Default>(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        raw: &str,
        read: Read,
    ) -> Result<(Option<T>, Option<String>)> {
        let Some(Entry { key, etag, claim, .. }) = self.find_current(backend, cipher, raw, read).await? else {
            return Ok((None, None));
        };
        Ok((Some(decode(&key, &claim?.value)?), Some(etag)))
    }

    /// The entry `raw` points at, in the layout that the epoch record confirms.
    async fn find_current(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        raw: &str,
        read: Read,
    ) -> Result<Option<Entry>> {
        let mut epoch = self.current_epoch(backend, cipher, read, Asker::Lookup(raw)).await?;
        for _ in 0..MAX_EPOCH_CHANGES {
            let found = self.find(backend, cipher, raw, epoch, read).await?;
            let now = self.fetch_epoch(backend, cipher, read, Asker::Lookup(raw)).await?;
            if now.prefix_bits == epoch.prefix_bits {
                return Ok(found);
            }
            epoch = now;
        }
        Err(self.epoch_kept_changing())
    }

    /// Claims what every entry of `collection` should have here, exactly as
    /// [`crate::SecondaryIndex::reindex`] does, conflicts and errors included.
    ///
    /// An index that lost everything, its layout record too, starts over
    /// unsharded: rebalance it again if it needs to be. With claims left but no
    /// record, or a damaged one, this fails like any other call.
    pub async fn reindex<T, P, I>(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        collection: &Collection,
        pointers: impl Fn(&str, &T) -> I,
    ) -> Result<ReindexReport>
    where
        T: DeserializeOwned + Default,
        P: Serialize + DeserializeOwned + Default + PartialEq,
        I: IntoIterator<Item = (String, P)>,
    {
        self.segment.ensure_in_use(backend, cipher).await?;
        let mut report = ReindexReport::default();
        let mut entities = Entities::new(backend, cipher, collection);
        while let Some((name, entity)) = entities.next::<T>().await? {
            report.entities += 1;
            for (raw, pointer) in pointers(&name, &entity) {
                let held = self
                    .claim_or_match(backend, cipher, &raw, &pointer)
                    .await
                    .with_context(|| format!("reindex: couldn't index entry {name:?}"));
                match held {
                    Ok(held) => report.record(&name, raw, held),
                    Err(error) if is_corrupt(&error) => {
                        let place = self.unreadable_place(backend, cipher, &raw).await?;
                        entities.go_on_past(|| Ok(place), error)?;
                    }
                    Err(error) => return Err(error),
                }
            }
        }
        // Out of use meanwhile, nothing that was written since is ever found.
        self.segment.ensure_in_use(backend, cipher).await?;
        Ok(entities.finish(report))
    }

    /// Which of the keys `raw` can live under has the object that can't be read.
    ///
    /// # Errors
    ///
    /// When it is the layout record: without it no value has a place.
    async fn unreadable_place(&self, backend: &dyn Backend, cipher: &Cipher, raw: &str) -> Result<String> {
        let epoch = self
            .fetch_epoch(backend, cipher, Read::Uncached, Asker::Lookup(raw))
            .await?;
        for key in self.lookup_keys(raw, epoch)? {
            let is_unreadable = match read_uncached(backend, &key).await {
                Ok(stored) => stored.is_some_and(|(sealed, _)| open_entry(cipher, &key, &sealed).is_err()),
                Err(error) => is_corrupt(&error),
            };
            if is_unreadable {
                return Ok(key);
            }
        }
        // It opens and doesn't hold a pointer of this index.
        self.key_for(raw, epoch.prefix_bits)
    }

    /// Whether `raw` points at `value` once this returns, claiming it if it was
    /// free.
    async fn claim_or_match<T>(&self, backend: &dyn Backend, cipher: &Cipher, raw: &str, value: &T) -> Result<bool>
    where
        T: Serialize + DeserializeOwned + Default + PartialEq,
    {
        let held = self
            .claim_or_compare(backend, cipher, raw, &encode(raw, value)?, |key, held| {
                Ok(decode::<T>(key, held)? == *value)
            })
            .await?;
        Ok(held != Held::ByAnother)
    }

    /// Claims `raw` for `value`, serialized, unless it is claimed already, and then
    /// tells with `is_same` whether for that. One that is and doesn't have the
    /// indexed value next to it gets it, as in [`crate::SecondaryIndex::reindex`].
    pub(crate) async fn claim_or_compare(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        raw: &str,
        value: &[u8],
        is_same: impl Fn(&str, &[u8]) -> Result<bool>,
    ) -> Result<Held> {
        for _ in 0..MAX_UPDATE_ATTEMPTS {
            // Any other answer goes by what is there, whoever wrote it.
            if matches!(
                self.claim_encoded(backend, cipher, raw, value).await?,
                Claimed::Now | Claimed::Before
            ) {
                return Ok(Held::Now);
            }
            // `None`: released since the claim was refused.
            let Some(Entry { key, etag, claim, .. }) = self.find_current(backend, cipher, raw, Read::Uncached).await?
            else {
                continue;
            };
            let claim = claim?;
            if !is_same(&key, &claim.value)? {
                return Ok(Held::ByAnother);
            }
            if claim.indexed.is_some() || !matches!(self.segment, Segment::Hashed(_)) {
                return Ok(Held::Before);
            }
            let named = Claim {
                indexed: Some(raw.as_bytes().to_vec()),
                ..claim
            };
            // To whoever is moving or releasing it this is one more write of the same
            // claim: they look again.
            if backend
                .put_cas(&key, seal_claim(cipher, &key, &named)?, Some(&etag))
                .await?
                == Cas::Ok
            {
                return Ok(Held::Now);
            }
        }
        crate::error::fail!(
            Conflict,
            "{}/{}: one value was claimed and released {MAX_UPDATE_ATTEMPTS} times during one call",
            self.root,
            self.kind
        )
    }

    /// Frees `raw` in every layout it is in. Releasing a segment nobody
    /// claimed is not an error. A claim of it that was [queued](crate::SpooledBackend::enqueue)
    /// before is dropped.
    ///
    /// # Errors
    ///
    /// `raw` may still be claimed: the epoch or the entry couldn't be read, so
    /// there was no telling which keys to delete, or a delete didn't land. Or it was released
    /// and claimed again, for the same value, before this could tell: that claim stays.
    pub async fn release(&self, backend: &dyn Backend, cipher: &Cipher, raw: &str) -> Result<()> {
        let mut epoch = self
            .fetch_epoch(backend, cipher, Read::Uncached, Asker::Lookup(raw))
            .await?;
        // What is being released, kept across retries so that starting over
        // doesn't delete a claim somebody else made after this one was freed.
        let mut releasing = None;
        // What was queued before for any of its keys goes too.
        let mut queued = QueuedAt::default();
        for _ in 0..MAX_EPOCH_CHANGES {
            if releasing.is_none() {
                let read = self.stored(backend, cipher, raw, epoch);
                let (found, noticed) = before_removing_key(Look::ForAny, read).await;
                let found = found?;
                // Same as in `resolve`: only on the current layout is it sure
                // to be the claim to release.
                let now = self
                    .fetch_epoch(backend, cipher, Read::Uncached, Asker::Lookup(raw))
                    .await?;
                if now.prefix_bits != epoch.prefix_bits {
                    epoch = now;
                    continue;
                }
                if found.is_none() {
                    if noticed.drop_all(backend).await? == Cas::Ok {
                        return Ok(());
                    }
                    // Delivered meanwhile.
                    continue;
                }
                queued = noticed;
                releasing = found;
            }
            if let Some(releasing) = &releasing {
                // Old key first: once it is gone, a move already under way
                // takes back whatever it copies. The other way round, a copy
                // landing between the two deletes would outlive both.
                let old_key = self.old_key_for(raw, epoch)?;
                for key in old_key.into_iter().chain([self.key_for(raw, epoch.prefix_bits)?]) {
                    release_entry(backend, cipher, &key, releasing).await?;
                }
            }
            let now = self
                .fetch_epoch(backend, cipher, Read::Uncached, Asker::Lookup(raw))
                .await?;
            if now.prefix_bits != epoch.prefix_bits {
                epoch = now;
                continue;
            }
            // Last, or a release that fails would lose it.
            if queued.drop_all(backend).await? == Cas::Ok {
                return Ok(());
            }
            releasing = None;
        }
        Err(self.epoch_kept_changing())
    }

    /// Claims in this index all that it has under the bucket's secret, for the one
    /// of the rehash under way: [`crate::SecondaryIndex::rehash`], which says how to
    /// run it and what it reports.
    ///
    /// The new layout starts unsharded. To have it sharded before it is in use,
    /// rebalance this index first, or again after.
    ///
    /// # Errors
    ///
    /// As [`crate::SecondaryIndex::rehash`], and [`crate::ErrorKind::Conflict`]
    /// when the layout in use is being rebalanced, or was while this ran: a claim
    /// could have moved past the listing. Complete that and run this again.
    pub async fn rehash(&self, backend: &dyn Backend, cipher: &Cipher) -> Result<RehashReport> {
        let next = hasher_of(&self.segment, &self.root, &self.kind)?;
        let rehash = Rehash::new(backend, cipher, (&self.root, &self.kind), next).await?;
        let old = ShardedIndex::new(self.root.as_str(), self.kind.as_str(), rehash.current());
        let (epoch, etag) = old.stored_epoch(backend, cipher, Read::Uncached, Asker::Index).await?;
        if epoch.prev_prefix_bits.is_none() {
            let report = rehash
                .run(Layout::Sharded(&old, epoch.prefix_bits), To::Sharded(self))
                .await?;
            let (now, now_etag) = old.read_epoch(backend, cipher, Read::Uncached).await?;
            // By what it says too: `reencrypt` changes the etag and moves nothing.
            if now_etag == etag || now == epoch {
                return Ok(report);
            }
        }
        crate::error::fail!(
            Conflict,
            "rehash: {}/{} is being rebalanced, or was meanwhile: complete that and run this again",
            self.root,
            self.kind
        )
    }

    /// Deletes the claims this index holds outside its hashed layout, each only
    /// if the hashed layout has it too, and the epoch records left without any:
    /// those from before it was hashed, made with `from`, and those of an
    /// earlier secret after a rehash. A sharded index gets to its hashed layout
    /// through [`Self::reindex`], with writers stopped; this is the step after
    /// the application reads it. `known` is a value claimed in this index now.
    /// What is deleted and what is kept, as in
    /// [`crate::SecondaryIndex::clear_unhashed`]. The epoch record goes once no
    /// claim is seen next to it: one that a writer of the old layout makes right
    /// after that can't be found any more. Where [`Backend::hides_nested_keys`], as on MinIO,
    /// it goes only once every shard is seen to be listed whole, with a small object that this
    /// writes there and removes, and stays in [`UnhashedClearReport::skipped`] otherwise: claims
    /// could be there all the same.
    ///
    /// # Errors
    ///
    /// As [`crate::SecondaryIndex::clear_unhashed`], except that a `from` that
    /// isn't the right one is no error: the claims are kept and reported.
    /// [`crate::ErrorKind::Conflict`] while this index is being rebalanced.
    pub async fn clear_unhashed(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        from: Segment,
        known: &str,
    ) -> Result<UnhashedClearReport> {
        let (epoch, _etag) = self.stored_epoch(backend, cipher, Read::Uncached, Asker::Index).await?;
        if epoch.prev_prefix_bits.is_some() {
            crate::error::fail!(
                Conflict,
                "clear_unhashed: {}/{} is being rebalanced, complete that first",
                self.root,
                self.kind
            );
        }
        let index = (self.root.as_str(), self.kind.as_str(), &self.segment);
        let clear = Clear::new(backend, cipher, index, &from, Layout::Sharded(self, epoch.prefix_bits)).await?;
        clear.run(known.as_bytes()).await
    }

    /// Doubles `prefix_bits`, keeping the old layout (`prev_prefix_bits`)
    /// readable until [`Self::complete_rebalance`] has emptied it.
    /// Refuses if a rebalance is already in flight -- callers should check
    /// [`Self::occupancy`]/retry, not stack rebalances.
    ///
    /// # Errors
    ///
    /// [`crate::ErrorKind::Refused`] on a [`Backend`] whose [`Backend::delete_cas`]
    /// always refuses: [`Self::complete_rebalance`] could never finish there. The
    /// index goes on working with the shards it has. The same where the store may leave its
    /// claims out of its listings, or does so now, see [`Self::claim_once`]; there a rebalance
    /// begun by an earlier version stays in flight too, with every claim reachable.
    pub async fn begin_rebalance(&self, backend: &dyn Backend, cipher: &Cipher) -> Result<()> {
        let (mut epoch, etag) = self.stored_epoch(backend, cipher, Read::Uncached, Asker::Index).await?;
        if epoch.prev_prefix_bits.is_some() {
            crate::error::fail!(
                Conflict,
                "a rebalance is already in progress for {}/{}",
                self.root,
                self.kind
            );
        }
        if epoch.prefix_bits >= MAX_PREFIX_BITS {
            crate::error::fail!(
                InvalidInput,
                "{}/{} is already at the {MAX_PREFIX_BITS}-bit shard ceiling ({} shards), refusing to grow further",
                self.root,
                self.kind,
                1u32 << MAX_PREFIX_BITS
            );
        }
        ensure_index_listed(backend, &self.root, &self.kind).await?;
        self.check_conditional_delete(backend).await?;
        epoch.prev_prefix_bits = Some(epoch.prefix_bits);
        epoch.prefix_bits = epoch.prefix_bits.saturating_add(1).min(MAX_PREFIX_BITS);
        epoch.epoch = epoch.epoch.wrapping_add(1);
        match put_json(backend, &self.epoch_key(), &epoch, etag.as_deref(), cipher).await? {
            Cas::Ok => {
                *self.epoch_cache.lock().unwrap() = None;
                Ok(())
            }
            Cas::Conflict => crate::error::fail!(Conflict, "shard epoch changed concurrently, retry begin_rebalance"),
        }
    }

    /// Fails where [`Self::complete_rebalance`] would, by asking for the delete of a
    /// key that nothing is ever stored at. It is one of this index's, so that
    /// credentials limited to its prefix may ask.
    async fn check_conditional_delete(&self, backend: &dyn Backend) -> Result<()> {
        let key = format!("{}{DELETE_CHECK}", self.directory());
        // Whatever the answer, that there is one is what counts.
        let _ = ask_conditional_delete(backend, &key).await.with_context(|| {
            format!(
                "{}/{} can't be rebalanced: moving its entries takes a conditional delete",
                self.root, self.kind
            )
        })?;
        Ok(())
    }

    /// Copies every entry still sitting under the old shard layout to its
    /// correctly-hashed new shard, then clears `prev_prefix_bits` -- a no-op
    /// if no rebalance is in flight. Safe to call repeatedly (a crash
    /// mid-copy just means some entries were already moved, or copied and not
    /// yet deleted; re-running picks up from either).
    ///
    /// A run that dies can leave a reservation on the new key of an entry that
    /// was being released. It counts for nothing, though [`Self::occupancy`]
    /// includes it, and goes with the next claim of that segment.
    ///
    /// `Ok(())` doesn't mean the rebalance is over: if the old layout keeps
    /// changing after several passes, it stays in flight, with every entry
    /// reachable, for a later call to finish.
    ///
    /// Once it is over it lists the whole index again, for the claims that were left in earlier
    /// layouts by callers that died before they could withdraw them, and deletes them. That it
    /// couldn't is only logged: nothing finds them. One written after that goes with the next
    /// rebalance, or with [`Self::maybe_rebalance`].
    ///
    /// Needs [`Backend::delete_cas`]: a plain delete could discard a release
    /// that landed since the entry was read. On a backend that
    /// always refuses it this fails and the rebalance stays in flight, with every entry reachable.
    /// [`Self::begin_rebalance`] refuses to start one there; up to v0.7.1 it did.
    ///
    /// Where [`Backend::hides_nested_keys`], as on MinIO, it writes a small object in each old
    /// shard, once there is nothing left to move, to see that the store lists it, and removes it.
    ///
    /// # Errors
    ///
    /// [`crate::ErrorKind::Refused`], with the rebalance in flight and every entry reachable, if
    /// the store leaves an old shard out of its listings, as MinIO does while there is an object
    /// at the key of its directory (`users.index/email/0`), or what is left of a deleted one.
    ///
    /// [`crate::ErrorKind::Conflict`], with the rebalance in flight as well, while a claim made in the old layout may
    /// still land there, where nobody would find it afterwards: one that was cut off, as with [`crate::delete_prefix`],
    /// or one that is [queued](crate::SpooledBackend::enqueue), by any process that shares the spool directory, until
    /// its [`crate::SpooledBackend::recover_pending`] has delivered it. One that its caller only gave up on is waited for.
    pub async fn complete_rebalance(&self, backend: &dyn Backend, cipher: &Cipher) -> Result<()> {
        let (epoch, etag) = self.stored_epoch(backend, cipher, Read::Uncached, Asker::Index).await?;
        let Some(prev_bits) = epoch.prev_prefix_bits else {
            return Ok(());
        };
        // A claim that isn't listed would be out of reach once the old layout is over.
        ensure_index_listed(backend, &self.root, &self.kind).await?;
        let old_shard_count = 1u32 << prev_bits;
        let index = self.directory();
        // The two layouts share directories, and what is on its way to the new one has nothing to wait for.
        let has_to_move = |key: &str| {
            let shard = key.strip_prefix(&index).and_then(|name| name.split_once('/'));
            shard.is_some_and(|(shard, _)| {
                let target = self.move_target(key, &format!("{index}{shard}/"), prev_bits, epoch.prefix_bits);
                target.is_ok_and(|target| target.is_some())
            })
        };
        if let Some(spool) = backend.as_spool() {
            let queued = spool.queued_under(&index, Wanted::Creations).await?;
            if queued.iter().any(|key| has_to_move(key)) {
                crate::error::fail!(
                    Conflict,
                    "the rebalance of {}/{} stays in flight: there are queued writes that would create claims in its old \
                     layout. Deliver them with SpooledBackend::recover_pending, each in the process that queued it if that is \
                     running, and complete it again",
                    self.root,
                    self.kind
                );
            }
        }

        // Copy in passes rather than once: a claimant that read the epoch
        // before this rebalance began can still land a write on the old
        // layout after a pass listed that shard. It withdraws the write
        // itself, unless it died first. Re-scanning until a whole pass finds
        // nothing left means `prev_prefix_bits` below only ever gets cleared
        // once the old layout is verified empty, not just "empty as of one
        // snapshot".
        const MAX_COPY_PASSES: u32 = 5;
        let mut settled = false;
        for _ in 0..MAX_COPY_PASSES {
            let mut moved_any = false;
            // Before each pass, as the last one has to see them.
            creations_ended(backend, &index, has_to_move).await?;
            for old_shard in 0..old_shard_count {
                let prefix = self.shard_prefix(old_shard, prev_bits);
                for old_key in list_all_keys(backend, &prefix).await? {
                    if let Some(new_key) = self.move_target(&old_key, &prefix, prev_bits, epoch.prefix_bits)? {
                        moved_any |= move_entry(backend, cipher, &old_key, &new_key).await?;
                    }
                }
            }
            if !moved_any {
                settled = true;
                break;
            }
        }
        // Still draining after `MAX_COPY_PASSES` (writes or another mover
        // keep changing the old layout under each pass) -- leave
        // `prev_prefix_bits` set so `resolve()` keeps checking the old
        // layout too, and a later maintenance-triggered `complete_rebalance`
        // call can keep draining it, instead of silently abandoning
        // stragglers by declaring the rebalance done anyway.
        if !settled || !self.is_old_layout_empty(backend, prev_bits, epoch.prefix_bits).await? {
            return Ok(());
        }

        let done = ShardEpoch {
            prev_prefix_bits: None,
            ..epoch
        };
        match or_look_again(put_json(backend, &self.epoch_key(), &done, etag.as_deref(), cipher).await)? {
            Cas::Ok => {
                *self.epoch_cache.lock().unwrap() = None;
                self.remove_all_strays(backend, cipher, done).await;
                Ok(())
            }
            // Someone else already completed (or started another) rebalance
            // -- leave it to them rather than clobbering a newer epoch.
            Cas::Conflict => Ok(()),
        }
    }

    /// Where a rebalance from `prev_bits` moves the entry it has listed at `old_key`, under
    /// `prefix`. `None` if it stays.
    fn move_target(&self, old_key: &str, prefix: &str, prev_bits: u8, bits: u8) -> Result<Option<String>> {
        if is_witness(old_key) {
            return Ok(None);
        }
        let segment_encoded = old_key
            .strip_prefix(prefix)
            .and_then(|s| s.strip_suffix(".json"))
            .ok_or_else(|| {
                crate::error::ErrorKind::Corrupt.tag(anyhow!("{old_key}: doesn't match this index's own key shape"))
            })?;
        let new_key = self.key_for_listed(segment_encoded, bits)?;
        if new_key == old_key {
            return Ok(None); // this entry's shard didn't actually change
        }
        if self.key_for_listed(segment_encoded, prev_bits)? != old_key {
            // Not where the old layout keeps this segment, so
            // nothing resolves it: a write stranded by an earlier
            // rebalance. Moving it could displace the real entry. It
            // goes with the strays once this one is over.
            return Ok(None);
        }
        Ok(Some(new_key))
    }

    /// If only a layout from before `epoch` keeps the segment that `key` names there, where it is
    /// now. The shard of a segment and the length of its name never shrink with more bits, so no
    /// later layout has it at `key` again.
    fn place_of_stray(&self, key: &str, root: &str, epoch: ShardEpoch) -> Option<String> {
        let (_shard, encoded) = key.strip_prefix(root)?.split_once('/')?;
        let name = encoded.strip_suffix(".json")?;
        let is_at = |index: &ShardedIndex, bits| index.key_for_listed(name, bits).is_ok_and(|at| at == key);
        let is_in_use = |index: &ShardedIndex| {
            is_at(index, epoch.prefix_bits) || epoch.prev_prefix_bits.is_some_and(|prev| is_at(index, prev))
        };
        if is_in_use(self) || !(0..epoch.prefix_bits).any(|bits| is_at(self, bits)) {
            return None;
        }
        // The segment decides the shard and isn't recorded: opened with the wrong one, an index would
        // take good claims for strays.
        let other = match self.segment {
            Segment::Raw => Some(Segment::Base64),
            Segment::Base64 => Some(Segment::Raw),
            Segment::Hashed(_) => None,
        };
        if other.is_some_and(|other| is_in_use(&ShardedIndex::new(self.root.as_str(), self.kind.as_str(), other))) {
            return None;
        }
        self.key_for_listed(name, epoch.prefix_bits).ok()
    }

    /// Deletes those of `keys` that are strays by `epoch`, which was the record a moment ago. None of
    /// them was ever acknowledged: their claimants read the record after writing, and it had another
    /// layout by then. One that is still about to withdraw its write copes with finding it gone, as
    /// when a rebalance drops it.
    ///
    /// Best-effort, as nothing but the space they take depends on it.
    async fn remove_strays(&self, backend: &dyn Backend, cipher: &Cipher, epoch: ShardEpoch, keys: &[String]) {
        let root = self.directory();
        let strays = keys
            .iter()
            .filter_map(|key| Some((key, self.place_of_stray(key, &root, epoch)?)));
        let strays: Vec<_> = strays.collect();
        if strays.is_empty() {
            return;
        }
        // An index that was emptied starts over with the first layout.
        match self.read_epoch(backend, cipher, Read::Uncached).await {
            Ok((now, Some(_))) if now == epoch => {}
            _ => return,
        }
        for (key, in_use) in strays {
            if let Err(error) = remove_stray(backend, cipher, key, &in_use).await {
                tracing::warn!(target: "s3db::sharded_index", key = %crate::redact::key(key), cause = %crate::redact::cause(error.as_ref()), "couldn't delete a claim that was left in an earlier layout of its index, where nothing looks for it");
            }
        }
    }

    /// [`Self::remove_strays`] of the whole index: the directories of the earliest layouts have
    /// shorter names, so no later one lists them.
    async fn remove_all_strays(&self, backend: &dyn Backend, cipher: &Cipher, epoch: ShardEpoch) {
        let root = self.directory();
        let mut after: Option<String> = None;
        loop {
            let page = match backend.list_page(&root, after.as_deref(), PAGE_KEYS).await {
                Ok(page) => page,
                Err(error) => {
                    tracing::warn!(target: "s3db::sharded_index", cause = %crate::redact::cause(error.as_ref()), "couldn't look for claims that were left in earlier layouts of an index");
                    return;
                }
            };
            let keys: Vec<String> = page.entries.into_iter().map(|(key, _size)| key).collect();
            self.remove_strays(backend, cipher, epoch, &keys).await;
            match page.next_after {
                Some(next) => after = Some(next),
                None => return,
            }
        }
    }

    /// Whether the old layout, in which a whole pass has just found nothing to move, is
    /// really empty. Where [`Backend::hides_nested_keys`], an object at the key of a shard's
    /// directory keeps its entries out of those listings.
    ///
    /// # Errors
    ///
    /// [`crate::ErrorKind::Refused`] if the store leaves a shard out.
    async fn is_old_layout_empty(&self, backend: &dyn Backend, prev_bits: u8, bits: u8) -> Result<bool> {
        let hides = backend.hides_nested_keys().await.with_context(|| {
            format!(
                "couldn't tell whether the store lists every entry of {}/{}, so its rebalance stays in flight",
                self.root, self.kind
            )
        })?;
        if !hides {
            return Ok(true);
        }
        for shard in 0..1u32 << prev_bits {
            let prefix = self.shard_prefix(shard, prev_bits);
            let mut has_to_move = false;
            let is_whole = visit_whole(backend, &prefix, None, |key| {
                has_to_move |= self.move_target(&key, &prefix, prev_bits, bits)?.is_some();
                Ok(())
            });
            if !is_whole.await? {
                crate::error::fail!(
                    Refused,
                    "the rebalance of {}/{} stays in flight: this store, as MinIO does, leaves an object below another \
                     one's key out of its listings, and those of {prefix:?} are left out. Delete the object at {:?}, also \
                     if it seems to be gone, since what a conditional delete leaves there hides them too, and complete \
                     the rebalance again",
                    self.root,
                    self.kind,
                    prefix.trim_end_matches('/')
                );
            }
            if has_to_move {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Approximate entry count per current shard -- a real `list_prefix`
    /// scan per shard, not a read-back of whatever an external metrics
    /// system happens to have recorded (a `MetricsRecorder` in this crate
    /// is write-only, matching how most real metrics backends work: an app
    /// pushes to Prometheus/StatsD, it doesn't query its own last-pushed
    /// value back). Still reports each shard's count via `metrics.gauge`
    /// for observability, but the trigger decision below is based on the
    /// direct count this method just did, not a round-trip through the
    /// metrics system. This is an O(total entries) operation -- call it
    /// from periodic maintenance, never a request path.
    pub async fn occupancy(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        metrics: &dyn MetricsRecorder,
    ) -> Result<Vec<usize>> {
        let epoch = self.current_epoch(backend, cipher, Read::Cached, Asker::Count).await?;
        self.count_shards(backend, metrics, epoch, None).await
    }

    /// [`Self::occupancy`] in the layout of `epoch`. With a cipher, strays go too, see [`Self::remove_strays`].
    ///
    /// Not an `AsyncFn` for the caller to say what to do with the keys: nothing can ask that its future be `Send`, and
    /// that of [`Self::maybe_rebalance`] wasn't.
    async fn count_shards(
        &self,
        backend: &dyn Backend,
        metrics: &dyn MetricsRecorder,
        epoch: ShardEpoch,
        removes_strays: Option<&Cipher>,
    ) -> Result<Vec<usize>> {
        let shard_count = 1u32 << epoch.prefix_bits;
        let mut counts = Vec::with_capacity(shard_count as usize);
        let kind = escape_label_value(&self.kind);
        for shard in 0..shard_count {
            let prefix = self.shard_prefix(shard, epoch.prefix_bits);
            let keys = list_all_keys(backend, &prefix).await?;
            if let Some(cipher) = removes_strays {
                self.remove_strays(backend, cipher, epoch, &keys).await;
            }
            let count = keys.len();
            metrics.gauge(
                &format!("s3db_shard_occupancy{{kind=\"{kind}\",shard=\"{shard}\"}}"),
                count as f64,
            );
            counts.push(count);
        }
        Ok(counts)
    }

    /// Automatic trigger for [`Self::begin_rebalance`]: if any shard's
    /// occupancy exceeds `threshold`, starts a rebalance and returns
    /// `true`. Deliberately conservative — call from a periodic
    /// maintenance pass, not a request path (see [`Self::occupancy`]'s own
    /// cost note), and pick `threshold` well above the expected average
    /// (2x is the doc's own suggestion) so noise in an approximate count
    /// doesn't trigger a rebalance nobody needed.
    ///
    /// It also deletes, of what it lists, the claims that were left in an earlier layout by a caller
    /// that died before it could withdraw them. They count for nothing.
    ///
    /// # Errors
    ///
    /// Among others those of [`Self::begin_rebalance`], once a shard is over
    /// `threshold`. On a backend whose [`Backend::delete_cas`] always refuses
    /// that is every call from then on: don't call this there.
    pub async fn maybe_rebalance(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        metrics: &dyn MetricsRecorder,
        threshold: usize,
    ) -> Result<bool> {
        let epoch = self.current_epoch(backend, cipher, Read::Cached, Asker::Count).await?;
        if epoch.prev_prefix_bits.is_some() {
            return Ok(false); // already migrating, don't stack another
        }
        if epoch.prefix_bits >= MAX_PREFIX_BITS {
            return Ok(false); // already at the shard ceiling, nothing more to do
        }
        let counts = self.count_shards(backend, metrics, epoch, Some(cipher)).await?;
        if counts.into_iter().any(|c| c > threshold) {
            self.begin_rebalance(backend, cipher).await?;
            return Ok(true);
        }
        Ok(false)
    }
}

/// First byte of what a rebalance leaves on a new key while an entry is on its
/// way there. MessagePack never uses it, so no claim's own value starts with it.
/// What comes next tells it from an entry with its value, see [`HashedEntry`].
const IN_TRANSIT: u8 = MARK;
/// Follows [`IN_TRANSIT`] in a reservation. Then come random bytes, which keep two
/// reservations apart whatever the sealing does. Part of the stored layout.
const RESERVATION: u8 = 0;

/// What a key of the index holds.
enum Stored {
    /// Nobody's: a rebalance started moving an entry here.
    Reserved,
    Claim(Claim),
}

pub(crate) struct Claim {
    /// What it is a claim of, if it says so: see [`HashedEntry`].
    pub(crate) indexed: Option<Vec<u8>>,
    /// The caller's value, serialized.
    pub(crate) value: Vec<u8>,
    /// The [`sealed_hash`] of the write a [`COPY`] was made from. Claims that releases up to 0.8.x
    /// moved don't have it.
    origin: Option<String>,
}

impl Claim {
    /// The claim that `plain` is, apart from what a [`COPY`] says of its origin.
    fn parse(key: &str, plain: &[u8], origin: Option<String>) -> Result<Self> {
        let entry = HashedEntry::parse(plain).with_context(|| format!("{key} is invalid"))?;
        Ok(Claim {
            indexed: entry.indexed.map(<[u8]>::to_vec),
            value: entry.stored.to_vec(),
            origin,
        })
    }
}

/// What [`ShardedIndex::claim_or_compare`] found or did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Held {
    /// Written by this call.
    Now,
    Before,
    ByAnother,
}

/// The entry a segment points at.
struct Entry {
    key: String,
    sealed: Vec<u8>,
    etag: String,
    /// An entry that doesn't open is still there, and has to be releasable.
    claim: Result<Claim>,
}

fn open_entry(cipher: &Cipher, key: &str, sealed: &[u8]) -> Result<Stored> {
    let plain = cipher
        .open(key, sealed)
        .map_err(|e| crate::error::ErrorKind::Corrupt.context(e, format!("couldn't open {key}")))?;
    if plain.starts_with(&[IN_TRANSIT, RESERVATION]) {
        return Ok(Stored::Reserved);
    }
    Ok(Stored::Claim(
        match split_copy(&plain).with_context(|| format!("{key} is invalid"))? {
            Some((origin, entry)) => Claim::parse(key, entry, Some(String::from_utf8_lossy(origin).into_owned()))?,
            None => Claim::parse(key, &plain, None)?,
        },
    ))
}

/// The claim at `key`, `None` for a reservation.
pub(crate) fn open_claim(cipher: &Cipher, key: &str, sealed: &[u8]) -> Result<Option<Claim>> {
    Ok(match open_entry(cipher, key, sealed)? {
        Stored::Reserved => None,
        Stored::Claim(claim) => Some(claim),
    })
}

/// [`open_entry`] for an entry that is only going to be compared, never decoded.
/// One that doesn't open stands for itself as raw bytes: a corrupt entry must
/// stay releasable. `None` for a reservation.
fn open_lenient(cipher: &Cipher, key: &str, sealed: Vec<u8>) -> Option<Claim> {
    match open_entry(cipher, key, &sealed) {
        Ok(Stored::Reserved) => None,
        Ok(Stored::Claim(claim)) => Some(claim),
        Err(_) => Some(Claim {
            indexed: None,
            value: sealed,
            origin: None,
        }),
    }
}

fn seal_reservation(cipher: &Cipher, key: &str) -> Result<Vec<u8>> {
    let mut plain = [0u8; 18];
    getrandom::fill(&mut plain[2..]).map_err(|e| anyhow!("generating a shard reservation: {e}"))?;
    plain[..2].copy_from_slice(&[IN_TRANSIT, RESERVATION]);
    cipher.seal(key, &plain, CompressionStrategy::None)
}

/// Seals `claim` for `key`: as a [`COPY`] while it has an origin.
fn seal_claim(cipher: &Cipher, key: &str, claim: &Claim) -> Result<Vec<u8>> {
    let mut plain = match &claim.origin {
        Some(origin) => [&[IN_TRANSIT, COPY], origin.as_bytes()].concat(),
        None => Vec::new(),
    };
    match &claim.indexed {
        Some(indexed) => plain.extend(HashedEntry::seal_form(indexed, &claim.value)?),
        None => plain.extend(&claim.value),
    }
    cipher.seal(key, &plain, CompressionStrategy::None)
}

/// The bytes at `key` and their etag, past every cache.
async fn read_uncached(backend: &dyn Backend, key: &str) -> Result<Option<(Vec<u8>, String)>> {
    let (sealed, etag) = backend.get_uncached(key).await?;
    Ok(etag.map(|etag| (sealed, etag)))
}

/// What one claim wrote to layouts that turned out to be abandoned.
struct OwnWrites<'a> {
    /// The caller's value, serialized.
    value: &'a [u8],
    /// Whether they may be below the key of another entry, see [`crate::nesting`].
    may_nest: bool,
    hashes: Vec<String>,
    /// One of them was gone before it could be withdrawn. A rebalance either
    /// moved it or dropped it for losing to another.
    taken: bool,
}

impl OwnWrites<'_> {
    /// Whose `claim` is, which this call found in its way.
    fn tell(&self, claim: &Claim) -> Claimed {
        if claim.origin.as_ref().is_some_and(|origin| self.hashes.contains(origin)) {
            Claimed::Before
        } else if self.taken && claim.value == self.value {
            // A release up to 0.8.x that runs the rebalance takes the origin off the copy, and a
            // `reencrypt` before the move gives it another one.
            Claimed::Unknown
        } else {
            Claimed::ByAnother
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Claimed {
    Now,
    /// By an earlier write of the same call, moved here by a rebalance.
    Before,
    ByAnother,
    /// For the same value, by an earlier write of the same call or by another one.
    Unknown,
}

/// Writes `sealed` to `key` unless a claim is already there.
///
/// The caller has to have found the old key of a rebalance in flight free of
/// claims before this: that is what makes a reservation here worthless.
async fn claim_key(
    backend: &dyn Backend,
    cipher: &Cipher,
    key: &str,
    sealed: &[u8],
    own: &OwnWrites<'_>,
) -> Result<Claimed> {
    let mut reservation = None;
    for _ in 0..MAX_UPDATE_ATTEMPTS {
        let is_taken = reservation.is_none() && own.may_nest && may_create(backend, key).await? == Cas::Conflict;
        let mut unknown = None;
        if !is_taken {
            match backend.put_cas(key, sealed.to_vec(), reservation.as_deref()).await {
                Ok(Cas::Ok) => return Ok(Claimed::Now),
                Ok(Cas::Conflict) => {}
                // If it was there it isn't any more, and a copy that a rebalance made of it has its name. So it goes by what
                // there is now, as after a conflict.
                Err(error) if is_overtaken(&error) => unknown = Some(error),
                Err(error) => return Err(error),
            }
        }
        reservation = match read_uncached(backend, key).await? {
            None => None,
            Some((stored, etag)) => match open_lenient(cipher, key, stored) {
                None => Some(etag),
                Some(claim) => match (own.tell(&claim), unknown) {
                    // With the same value it may be this claim, which somebody sealed again.
                    (Claimed::ByAnother, Some(error)) if claim.value == own.value => return Err(error),
                    (told, _) => return Ok(told),
                },
            },
        };
    }
    crate::error::fail!(Conflict, "{key}: kept changing while it was being claimed")
}

/// Whose claim is at `key`, where a rebalance may have moved one of this claim's writes. `None`, if
/// there is none, is final: a reservation found there may be for such a write, seen before it was
/// withdrawn, and is deleted so that it doesn't become a copy of it afterwards.
async fn find_own_write(
    backend: &dyn Backend,
    cipher: &Cipher,
    key: &str,
    own: &OwnWrites<'_>,
) -> Result<Option<Claimed>> {
    for _ in 0..MAX_UPDATE_ATTEMPTS {
        let Some((stored, etag)) = read_uncached(backend, key).await? else {
            return Ok(None);
        };
        if let Some(claim) = open_lenient(cipher, key, stored) {
            return Ok(Some(own.tell(&claim)));
        }
        if or_look_again(delete_marking(backend, key, &etag).await)? == Cas::Ok {
            return Ok(None);
        }
    }
    crate::error::fail!(Conflict, "{key}: kept changing while it was being claimed")
}

/// Deletes `key` for as long as it holds `releasing`. Each delete is bound to
/// the version that was read, because the segment may be released and claimed
/// again in between. A conflict can also be a rebalance rewriting this same
/// entry, so it looks again instead of taking it for gone.
///
/// A reservation goes too, whoever it was made for: one made for this entry
/// would otherwise become a copy of it.
///
/// # Errors
///
/// [`crate::ErrorKind::Unconfirmed`] too if a delete is in doubt and `releasing` is there again: it may have been claimed after
/// it, for the same value. That claim stays.
async fn release_entry(backend: &dyn Backend, cipher: &Cipher, key: &str, releasing: &[u8]) -> Result<()> {
    let mut in_doubt = None;
    for _ in 0..MAX_UPDATE_ATTEMPTS {
        let Some((sealed, etag)) = before_removing(read_uncached(backend, key)).await? else {
            return Ok(());
        };
        match (open_lenient(cipher, key, sealed), in_doubt.take()) {
            (Some(claim), _) if claim.value != releasing => return Ok(()),
            (Some(_), Some(error)) => {
                return Err(anyhow::Error::context(
                    error,
                    format!("releasing {key}, which there is another claim of: it was kept"),
                ));
            }
            (_, doubt) => in_doubt = doubt,
        }
        match delete_marking(backend, key, &etag).await {
            Ok(Cas::Ok) => return Ok(()),
            Ok(Cas::Conflict) => {}
            Err(error) if is_version_gone(&error) => in_doubt = Some(error),
            Err(error) => return Err(error),
        }
    }
    crate::error::fail!(Conflict, "{key}: kept changing while it was being released")
}

/// Deletes `key` only while it still holds exactly the `sealed` bytes this
/// caller wrote. `false` if it doesn't: someone moved, released or replaced
/// that write, and it is no longer this caller's to take back.
async fn withdraw(backend: &dyn Backend, key: &str, sealed: &[u8]) -> Result<bool> {
    match read_uncached(backend, key).await? {
        // One that can't be told from that of a rebalance that had moved it counts as that: then the copy is looked for.
        Some((stored, etag)) if stored == sealed => {
            Ok(or_look_again(delete_marking(backend, key, &etag).await)? == Cas::Ok)
        }
        _ => Ok(false),
    }
}

/// Deletes the claim, or what is left of moving one, at `key`, unless it changes meanwhile. The layout
/// in use has its segment at `in_use`.
///
/// # Errors
///
/// Also if it is neither, as something of another application would be.
async fn remove_stray(backend: &dyn Backend, cipher: &Cipher, key: &str, in_use: &str) -> Result<()> {
    let Some((sealed, etag)) = read_uncached(backend, key).await? else {
        return Ok(());
    };
    if matches!(open_entry(cipher, key, &sealed)?, Stored::Claim(_)) && read_uncached(backend, in_use).await?.is_none()
    {
        // Up to v0.8.x a rebalance could end without the claims that such a store didn't list. Those
        // were good ones, and this may be all that is left of it.
        crate::error::check!(
            Refused,
            !backend.hides_nested_keys().await?,
            "{key} may be a claim that an earlier version left behind, and nobody has its value now: see to it with \
             reindex, or delete it"
        );
    }
    let _ = or_look_again(delete_marking(backend, key, &etag).await)?;
    Ok(())
}

/// Moves one entry between layouts, see this module's doc for the order.
/// `false` if there was nothing at `old_key` to move; `true` doesn't mean that
/// it moved, only that the old layout has to be looked at again.
async fn move_entry(backend: &dyn Backend, cipher: &Cipher, old_key: &str, new_key: &str) -> Result<bool> {
    let Some((sealed, old_etag)) = read_uncached(backend, old_key).await? else {
        return Ok(false); // already moved (or released) by someone else
    };
    let Stored::Claim(claim) = open_entry(cipher, old_key, &sealed)? else {
        // Left by an earlier rebalance, for an entry that was released.
        let _ = or_look_again(delete_marking(backend, old_key, &old_etag).await)?;
        return Ok(true);
    };
    // Of a copy it is that of the first write, the one that its claimant knows.
    let claim = Claim {
        origin: Some(claim.origin.unwrap_or_else(|| sealed_hash(&sealed))),
        ..claim
    };

    // Whether it lands or not: another run's reservation serves just as well.
    let reservation = seal_reservation(cipher, new_key)?;
    let _ = or_look_again(backend.put_cas(new_key, reservation, None).await)?;
    let Some((existing, new_etag)) = read_uncached(backend, new_key).await? else {
        return Ok(true); // released since, the next pass looks again
    };
    match open_entry(cipher, new_key, &existing)? {
        Stored::Reserved => {
            // After reading the reservation, never before: released from here
            // on, the entry takes the reservation with it.
            if read_uncached(backend, old_key)
                .await?
                .is_none_or(|(_, etag)| etag != old_etag)
            {
                let _ = or_look_again(delete_marking(backend, new_key, &new_etag).await)?;
                return Ok(true);
            }
            let copy = seal_claim(cipher, new_key, &claim)?;
            // Also if it was there and somebody replaced it since: the next pass goes by what there is then.
            if or_look_again(backend.put_cas(new_key, copy, Some(&new_etag)).await)? == Cas::Conflict {
                return Ok(true);
            }
        }
        // A copy another run made of this very entry. Or somebody holds the segment
        // under the current layout, and the old key is a claim that was never
        // acknowledged. It goes in both cases.
        Stored::Claim(_) => {}
    }
    // On a conflict the old key was released, withdrawn or dropped by another
    // run, or that can't be told from this delete. The copy stays as it is: a release deletes it, and the claimant
    // that withdrew its write has to recognize it.
    let _ = or_look_again(delete_marking(backend, old_key, &old_etag).await)?;
    Ok(true)
}
