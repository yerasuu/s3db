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
//! two-phase, gated by [`ShardEpoch`]: [`ShardedIndex::begin_rebalance`]
//! doubles `prefix_bits` and remembers the previous layout in
//! `prev_prefix_bits`; [`ShardedIndex::complete_rebalance`] moves every
//! entry to its new shard and then clears it. CAS only protects within one
//! key, never "this logical segment across the two shards it could be
//! under", so uniqueness while both layouts are live rests on an order every
//! participant follows:
//!
//! - **An entry is copied to its new key before its old one is deleted**, so
//!   a claimed segment always exists in at least one layout.
//! - **A claim checks the old key first, then creates the new one.** Finding
//!   the old key absent means the segment is free or already moved, and the
//!   create-only write tells those two apart. Writing the new layout also
//!   means nothing refills the old one while it drains.
//! - **A claim only counts once the epoch, read again after the write, still
//!   names the key it wrote.** That is what makes the cached epoch safe to
//!   start from: a claim that landed on an abandoned layout is withdrawn and
//!   retried rather than acknowledged where nobody will look for it.
//! - **A move whose old key vanished before it could delete it takes its copy
//!   back**, because that key was released (or withdrawn) in the meantime.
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
//! **one** [`ShardEpoch`] for the whole index, not one per old shard being
//! split. That means a rebalance in flight makes *every* claim and miss check
//! both layouts, not just those of the one shard actually being split -- a
//! real (if usually brief) cost the more general design would avoid.
//! Chosen deliberately for this crate: one epoch record is far simpler to
//! reason about and CAS correctly than a family of them, and a rebalance is
//! expected to be rare and short-lived, not a steady-state operation.

use crate::backend::{Backend, Cas, is_permanent};
use crate::cipher::{Cipher, CompressionStrategy};
use crate::index::Segment;
use crate::metrics::{MetricsRecorder, escape_label_value};
use crate::payload::{MAX_OBJECT_BYTES, delete_confirmed, get_json, get_json_uncached, list_all_keys, put_json};
use crate::shard::shard_of;
use anyhow::{Context, Result, anyhow, bail};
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

/// Durable rebalance state at `{root}/{kind}/.shard-epoch.json` -- see this
/// module's doc comment for the two-phase protocol it drives.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, serde::Serialize, serde::Deserialize)]
pub struct ShardEpoch {
    pub epoch: u32,
    pub prefix_bits: u8,
    /// `Some` only while a rebalance is in flight: the layout entries are
    /// still being moved out of, which every claim and read must check too.
    pub prev_prefix_bits: Option<u8>,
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

pub struct ShardedIndex {
    root: String,
    kind: String,
    segment: Segment,
    epoch_cache_ttl: Duration,
    epoch_cache: Mutex<Option<(Instant, ShardEpoch)>>,
}

impl ShardedIndex {
    pub fn new(root: impl Into<String>, kind: impl Into<String>, segment: Segment) -> Self {
        ShardedIndex {
            root: root.into(),
            kind: kind.into(),
            segment,
            epoch_cache_ttl: Duration::from_secs(5),
            epoch_cache: Mutex::new(None),
        }
    }

    fn epoch_key(&self) -> String {
        format!("{}/{}/.shard-epoch.json", self.root, self.kind)
    }

    fn shard_prefix(&self, shard: u32, prefix_bits: u8) -> String {
        let width = prefix_bits.div_ceil(4).max(1) as usize;
        format!("{}/{}/{shard:0width$x}/", self.root, self.kind)
    }

    fn key_for(&self, raw: &str, prefix_bits: u8) -> Result<String> {
        let shard = shard_of(raw, prefix_bits);
        Ok(format!(
            "{}{}.json",
            self.shard_prefix(shard, prefix_bits),
            self.segment.encode(raw)?
        ))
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
    async fn current_epoch(&self, backend: &dyn Backend, cipher: &Cipher, read: Read) -> Result<ShardEpoch> {
        if let Some((fetched_at, epoch)) = *self.epoch_cache.lock().unwrap()
            && fetched_at.elapsed() < self.epoch_cache_ttl
            && epoch.prev_prefix_bits.is_none()
        {
            return Ok(epoch);
        }
        self.fetch_epoch(backend, cipher, read).await
    }

    /// The epoch as stored right now, refreshing this handle's cache on the way.
    async fn fetch_epoch(&self, backend: &dyn Backend, cipher: &Cipher, read: Read) -> Result<ShardEpoch> {
        let key = self.epoch_key();
        let (epoch, _etag) = match read {
            Read::Cached => get_json::<ShardEpoch>(backend, &key, cipher).await?,
            Read::Uncached => get_json_uncached::<ShardEpoch>(backend, &key, cipher).await?,
        };
        *self.epoch_cache.lock().unwrap() = Some((Instant::now(), epoch));
        Ok(epoch)
    }

    fn epoch_kept_changing(&self) -> anyhow::Error {
        anyhow!(
            "{}/{}: the shard layout changed {MAX_EPOCH_CHANGES} times during one call",
            self.root,
            self.kind
        )
    }

    /// Create-only claim: `true` if `raw` was free and now points at
    /// `value`, `false` if it was already claimed -- same conflict semantics
    /// as [`crate::index::SecondaryIndex::claim_once`], including across a
    /// rebalance (see this module's doc for how).
    ///
    /// Costs one read of the epoch record on top of the write, which is what
    /// lets the claim be trusted whatever the cached epoch said.
    ///
    /// # Errors
    ///
    /// The outcome is unknown: `raw` may or may not be claimed. Resolve it
    /// before deciding anything.
    pub async fn claim_once<T: Serialize>(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        raw: &str,
        value: &T,
    ) -> Result<bool> {
        let plain = rmp_serde::to_vec_named(value).with_context(|| format!("serializing the claim of {raw}"))?;
        if plain.len() > MAX_OBJECT_BYTES {
            bail!(
                "{raw}: claim is {} bytes, over this crate's {MAX_OBJECT_BYTES}-byte limit for a single object",
                plain.len()
            );
        }
        let mut epoch = self.current_epoch(backend, cipher, Read::Uncached).await?;
        // Whether a rebalance took a write of this call before it could be
        // withdrawn. It either moved it, and the entry in the current layout is
        // this one, or dropped it for losing to another. Only the value can
        // tell which, so two claimants storing the same one could both be told
        // `true`: a value should name its owner.
        let mut taken = false;
        for _ in 0..MAX_EPOCH_CHANGES {
            let key = self.key_for(raw, epoch.prefix_bits)?;
            if let Some(old_key) = self.old_key_for(raw, epoch)?
                && let Some(held) = read_entry(backend, cipher, &old_key).await?
            {
                if !(taken && held == plain) {
                    return Ok(false);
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
            let written = backend.put_cas(&key, sealed.clone(), None).await?;
            // Before the epoch, which then confirms that nothing had moved yet.
            let held = written == Cas::Ok || taken && read_entry(backend, cipher, &key).await?.as_ref() == Some(&plain);
            let now = match self.fetch_epoch(backend, cipher, Read::Uncached).await {
                Ok(now) => now,
                Err(err) => {
                    // The caller is about to be told this failed, so don't
                    // leave the segment claimed by nobody if it can be helped.
                    if written == Cas::Ok {
                        let _ = withdraw(backend, &key, &sealed).await;
                    }
                    return Err(err);
                }
            };
            if self.key_for(raw, now.prefix_bits)? == key {
                return Ok(held);
            }
            // The write went to a layout a rebalance has since started
            // emptying, where it excludes nobody.
            taken |= written == Cas::Ok && !withdraw(backend, &key, &sealed).await?;
            epoch = now;
        }
        Err(self.epoch_kept_changing())
    }

    /// The entry `raw` currently points at in `epoch`'s layouts.
    async fn find(&self, backend: &dyn Backend, raw: &str, epoch: ShardEpoch, read: Read) -> Result<Option<Entry>> {
        let current = self.key_for(raw, epoch.prefix_bits)?;
        let mut on_old_key = None;
        for key in self.lookup_keys(raw, epoch)? {
            let (sealed, Some(etag)) = read.get(backend, &key).await? else {
                continue;
            };
            let entry = Entry { key, sealed, etag };
            if entry.key == current {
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
        let entry = self.find(backend, raw, epoch, Read::Uncached).await?;
        Ok(entry.map(|entry| comparable(cipher, &entry.key, entry.sealed)))
    }

    /// Resolves `raw` in whichever layout holds it. Costs one read of the epoch
    /// record on top of the entry's: neither a miss nor a hit counts until it
    /// confirms that the right layout was searched. On an abandoned one, what
    /// is found can be a claim that is about to be refused.
    pub async fn resolve<T: DeserializeOwned + Default>(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        raw: &str,
    ) -> Result<(Option<T>, Option<String>)> {
        let mut epoch = self.current_epoch(backend, cipher, Read::Cached).await?;
        for _ in 0..MAX_EPOCH_CHANGES {
            let found = self.find(backend, raw, epoch, Read::Cached).await?;
            let now = self.fetch_epoch(backend, cipher, Read::Cached).await?;
            if now.prefix_bits != epoch.prefix_bits {
                epoch = now;
                continue;
            }
            let Some(Entry { key, sealed, etag }) = found else {
                return Ok((None, None));
            };
            let plain = cipher
                .open(&key, &sealed)
                .with_context(|| format!("couldn't open {key}"))?;
            let value = rmp_serde::from_slice(&plain).with_context(|| format!("{key} is invalid"))?;
            return Ok((Some(value), Some(etag)));
        }
        Err(self.epoch_kept_changing())
    }

    /// Frees `raw` in every layout it is in. Releasing a segment nobody
    /// claimed is not an error.
    ///
    /// # Errors
    ///
    /// `raw` may still be claimed: the epoch or the entry couldn't be read, so
    /// there was no telling which keys to delete, or a delete didn't land.
    pub async fn release(&self, backend: &dyn Backend, cipher: &Cipher, raw: &str) -> Result<()> {
        let mut epoch = self.fetch_epoch(backend, cipher, Read::Uncached).await?;
        // What is being released, kept across retries so that starting over
        // doesn't delete a claim somebody else made after this one was freed.
        let mut releasing = None;
        for _ in 0..MAX_EPOCH_CHANGES {
            if releasing.is_none() {
                let found = self.stored(backend, cipher, raw, epoch).await?;
                // Same as in `resolve`: only on the current layout is it sure
                // to be the claim to release.
                let now = self.fetch_epoch(backend, cipher, Read::Uncached).await?;
                if now.prefix_bits != epoch.prefix_bits {
                    epoch = now;
                    continue;
                }
                if found.is_none() {
                    return Ok(());
                }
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
            let now = self.fetch_epoch(backend, cipher, Read::Uncached).await?;
            if now.prefix_bits == epoch.prefix_bits {
                return Ok(());
            }
            epoch = now;
        }
        Err(self.epoch_kept_changing())
    }

    /// Doubles `prefix_bits`, keeping the old layout (`prev_prefix_bits`)
    /// readable until [`Self::complete_rebalance`] has emptied it.
    /// Refuses if a rebalance is already in flight -- callers should check
    /// [`Self::occupancy`]/retry, not stack rebalances.
    pub async fn begin_rebalance(&self, backend: &dyn Backend, cipher: &Cipher) -> Result<()> {
        let (mut epoch, etag) = get_json_uncached::<ShardEpoch>(backend, &self.epoch_key(), cipher).await?;
        if epoch.prev_prefix_bits.is_some() {
            bail!("a rebalance is already in progress for {}/{}", self.root, self.kind);
        }
        if epoch.prefix_bits >= MAX_PREFIX_BITS {
            bail!(
                "{}/{} is already at the {MAX_PREFIX_BITS}-bit shard ceiling ({} shards), refusing to grow further",
                self.root,
                self.kind,
                1u32 << MAX_PREFIX_BITS
            );
        }
        epoch.prev_prefix_bits = Some(epoch.prefix_bits);
        epoch.prefix_bits = epoch.prefix_bits.saturating_add(1).min(MAX_PREFIX_BITS);
        epoch.epoch = epoch.epoch.wrapping_add(1);
        match put_json(backend, &self.epoch_key(), &epoch, etag.as_deref(), cipher).await? {
            Cas::Ok => {
                *self.epoch_cache.lock().unwrap() = None;
                Ok(())
            }
            Cas::Conflict => bail!("shard epoch changed concurrently, retry begin_rebalance"),
        }
    }

    /// Copies every entry still sitting under the old shard layout to its
    /// correctly-hashed new shard, then clears `prev_prefix_bits` -- a no-op
    /// if no rebalance is in flight. Safe to call repeatedly (a crash
    /// mid-copy just means some entries were already moved, or copied and not
    /// yet deleted; re-running picks up from either).
    ///
    /// Needs [`Backend::delete_cas`]: a plain delete could discard a release
    /// that landed since the entry was read. On a backend without it this
    /// fails and the rebalance stays in flight, with every entry reachable.
    pub async fn complete_rebalance(&self, backend: &dyn Backend, cipher: &Cipher) -> Result<()> {
        let (epoch, etag) = get_json_uncached::<ShardEpoch>(backend, &self.epoch_key(), cipher).await?;
        let Some(prev_bits) = epoch.prev_prefix_bits else {
            return Ok(());
        };
        let old_shard_count = 1u32 << prev_bits.min(31);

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
            for old_shard in 0..old_shard_count {
                let prefix = self.shard_prefix(old_shard, prev_bits);
                for old_key in list_all_keys(backend, &prefix).await? {
                    let segment_encoded = old_key
                        .strip_prefix(&prefix)
                        .and_then(|s| s.strip_suffix(".json"))
                        .with_context(|| format!("{old_key}: doesn't match this index's own key shape"))?;
                    let raw = self.segment.decode(segment_encoded)?;
                    let new_key = self.key_for(&raw, epoch.prefix_bits)?;
                    if new_key == old_key {
                        continue; // this entry's shard didn't actually change
                    }
                    if self.key_for(&raw, prev_bits)? != old_key {
                        // Not where the old layout keeps this segment, so
                        // nothing resolves it: a write stranded by an earlier
                        // rebalance. Moving it could displace the real entry.
                        tracing::warn!(target: "s3db::sharded_index", key = %crate::redact::key(&old_key), "skipping a misplaced index entry");
                        continue;
                    }
                    moved_any |= move_entry(backend, cipher, &old_key, &new_key).await?;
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
        if !settled {
            return Ok(());
        }

        let done = ShardEpoch {
            prev_prefix_bits: None,
            ..epoch
        };
        match put_json(backend, &self.epoch_key(), &done, etag.as_deref(), cipher).await? {
            Cas::Ok => {
                *self.epoch_cache.lock().unwrap() = None;
                Ok(())
            }
            // Someone else already completed (or started another) rebalance
            // -- leave it to them rather than clobbering a newer epoch.
            Cas::Conflict => Ok(()),
        }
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
        let epoch = self.current_epoch(backend, cipher, Read::Cached).await?;
        let shard_count = 1u32 << epoch.prefix_bits.min(31);
        let mut counts = Vec::with_capacity(shard_count as usize);
        let kind = escape_label_value(&self.kind);
        for shard in 0..shard_count {
            let prefix = self.shard_prefix(shard, epoch.prefix_bits);
            let count = list_all_keys(backend, &prefix).await?.len();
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
    pub async fn maybe_rebalance(
        &self,
        backend: &dyn Backend,
        cipher: &Cipher,
        metrics: &dyn MetricsRecorder,
        threshold: usize,
    ) -> Result<bool> {
        let epoch = self.current_epoch(backend, cipher, Read::Cached).await?;
        if epoch.prev_prefix_bits.is_some() {
            return Ok(false); // already migrating, don't stack another
        }
        if epoch.prefix_bits >= MAX_PREFIX_BITS {
            return Ok(false); // already at the shard ceiling, nothing more to do
        }
        let counts = self.occupancy(backend, cipher, metrics).await?;
        if counts.into_iter().any(|c| c > threshold) {
            self.begin_rebalance(backend, cipher).await?;
            return Ok(true);
        }
        Ok(false)
    }
}

/// One stored index entry, still sealed.
struct Entry {
    key: String,
    sealed: Vec<u8>,
    etag: String,
}

/// The plaintext of an entry that is only going to be compared, never decoded.
/// One that doesn't open stands for itself as raw bytes: a corrupt entry must
/// stay releasable.
fn comparable(cipher: &Cipher, key: &str, sealed: Vec<u8>) -> Vec<u8> {
    cipher.open(key, &sealed).unwrap_or(sealed)
}

/// The [`comparable`] plaintext stored at `key`, `None` if there is nothing.
async fn read_entry(backend: &dyn Backend, cipher: &Cipher, key: &str) -> Result<Option<Vec<u8>>> {
    let (sealed, etag) = backend.get_uncached(key).await?;
    Ok(etag.map(|_| comparable(cipher, key, sealed)))
}

/// Deletes `key` for as long as it holds `releasing`. Each delete is bound to
/// the version that was read, because the segment may be released and claimed
/// again in between. A conflict can also be a rebalance rewriting this same
/// entry, so it looks again instead of taking it for gone.
async fn release_entry(backend: &dyn Backend, cipher: &Cipher, key: &str, releasing: &[u8]) -> Result<()> {
    for _ in 0..crate::collection::MAX_UPDATE_ATTEMPTS {
        let (sealed, Some(etag)) = backend.get_uncached(key).await? else {
            return Ok(());
        };
        if comparable(cipher, key, sealed) != releasing {
            return Ok(());
        }
        match backend.delete_cas(key, &etag).await {
            Ok(Cas::Ok) => return Ok(()),
            Ok(Cas::Conflict) => {}
            // No conditional delete, so no rebalance can finish here either.
            // Refusing would leave every claim on such a backend unreleasable.
            Err(error) if is_permanent(&error) => return delete_confirmed(backend, key).await,
            Err(error) => return Err(error),
        }
    }
    bail!("{key}: kept changing while it was being released")
}

/// Deletes `key` only while it still holds exactly the `sealed` bytes this
/// caller wrote. `false` if it doesn't: someone moved, released or replaced
/// that write, and it is no longer this caller's to take back.
async fn withdraw(backend: &dyn Backend, key: &str, sealed: &[u8]) -> Result<bool> {
    match backend.get_uncached(key).await? {
        (stored, Some(etag)) if stored == sealed => Ok(backend.delete_cas(key, &etag).await? == Cas::Ok),
        _ => Ok(false),
    }
}

/// Moves one entry between layouts: create the new key, then delete the old
/// one if it is still the version that was copied. `false` if there was
/// nothing at `old_key` to move.
async fn move_entry(backend: &dyn Backend, cipher: &Cipher, old_key: &str, new_key: &str) -> Result<bool> {
    let (sealed, Some(old_etag)) = backend.get_uncached(old_key).await? else {
        return Ok(false); // already moved (or released) by someone else
    };
    let plain = cipher.open(old_key, &sealed)?;
    let resealed = cipher.seal(new_key, &plain, CompressionStrategy::None)?;
    let created = backend.put_cas(new_key, resealed.clone(), None).await? == Cas::Ok;
    if !created {
        let (existing, Some(new_etag)) = backend.get_uncached(new_key).await? else {
            return Ok(true); // released since the conflict, the next pass looks again
        };
        // A different value holds the segment under the current layout, and
        // the old key is a claim that was never acknowledged: drop it. The
        // same value is a copy left by another run, which may be alive and
        // about to take it back when it finds the old key gone. Rewriting it
        // makes the copy this run's, so that withdrawal no longer matches.
        if cipher.open(new_key, &existing)? == plain
            && backend.put_cas(new_key, resealed.clone(), Some(&new_etag)).await? == Cas::Conflict
        {
            return Ok(true);
        }
    }
    if backend.delete_cas(old_key, &old_etag).await? == Cas::Conflict && created {
        // Released (or withdrawn by its claimant) after it was read: keeping
        // the copy would leave the segment claimed for ever.
        withdraw(backend, new_key, &resealed).await?;
    }
    Ok(true)
}
