//! Which process is allowed to write a [`Table`](super::Table).
//!
//! A `Table` acknowledges a write as soon as its **local** WAL is durable and
//! holds it in an **in-process** memtable. Both words matter: they are what
//! make a write cheap, and they are also why a second process writing the same
//! table is not a supported configuration.
//!
//! Two writers do not merely see stale data. They corrupt the table's history:
//! a row's age is decided by the order its SSTable was appended to the
//! manifest, so if A writes `k=1` and B later writes `k=2` but A flushes
//! second, A's older value permanently wins. Nothing in the format records
//! when a row was written, so nothing downstream can resolve it.
//!
//! Making that safe for real (concurrent writers, last-write-wins per row)
//! means a timestamp or sequence number on every row, carried through the
//! WAL, the memtable, the SSTable blocks, and every merge in `Table::get`,
//! `Table::scan`, and the compactor — a change to the storage format, not a
//! coordination layer bolted on top. Until that exists, this module makes the
//! supported topology explicit and enforced instead of documented and hoped
//! for:
//!
//! - **One writer**, holding a [`WriterLease`]. A second process trying to
//!   acquire one is refused, loudly, at startup — rather than silently
//!   becoming the corruption above.
//! - **Any number of readers**, via [`Table::open_read_only`](super::Table::open_read_only),
//!   which never creates a WAL and refuses writes, so a reader can't drift
//!   into being an accidental second writer. A reader sees everything that has
//!   been flushed and nothing that hasn't, so its staleness is bounded by how
//!   often the writer flushes — see
//!   [`LsmMaintenanceConfig::flush_even_if_small`](super::LsmMaintenanceConfig::flush_even_if_small).
//!
//! # What the lease does and does not prevent
//!
//! It prevents the failure that actually happens: two instances of a service
//! started against the same table. The holder renews on a timer and stops
//! writing when a renewal finds the lease taken over, so a process that loses
//! its lease learns so within one renewal interval.
//!
//! It is **not a fence**. Between the moment a lease expires and the moment
//! its holder notices, that holder can still write, and S3 has no way to
//! reject the write on the lease's behalf — a real fence needs the storage
//! layer to check a token, which would mean a CAS against the lease on every
//! single write. So `ttl` should be comfortably longer than a flush takes, and
//! a taken-over lease should be treated as "the old writer may still be
//! finishing", not "the old writer is definitely gone".

use crate::backend::Backend;
use crate::cipher::{Cipher, CompressionStrategy};
use crate::clock::now_ms;
use crate::payload::get_json;
use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use std::time::Duration;

fn lease_key(root: &str) -> String {
    format!("{root}/WRITER-LEASE.json")
}

/// The stored lease. Deliberately in the table's own prefix rather than under
/// `.conf/`: it belongs to this table the same way its `MANIFEST.json` does,
/// and a table copied or backed up should carry it (or visibly not).
///
/// The default one, held by nobody and long expired, is what a released lease
/// leaves behind where it can't be deleted. Versions that don't know that take
/// it over like any expired lease.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeaseRecord {
    /// Whoever the caller says it is — a hostname, a pod name, a uuid. Only
    /// ever compared for equality and shown in errors, so its shape is the
    /// caller's business.
    pub holder_id: String,
    /// When the holder took the lease. Renewing it doesn't change this.
    pub acquired_at_ms: u64,
    pub renewed_at_ms: u64,
    pub ttl_ms: u64,
}

impl LeaseRecord {
    /// Whether this lease has gone unrenewed for longer than its own TTL,
    /// judged against `now`.
    pub fn is_expired(&self, now: u64) -> bool {
        now.saturating_sub(self.renewed_at_ms) > self.ttl_ms
    }
}

fn seal(cipher: &Cipher, key: &str, record: &LeaseRecord) -> Result<Vec<u8>> {
    let plain = rmp_serde::to_vec_named(record).with_context(|| format!("serializing {key}"))?;
    cipher.seal(key, &plain, CompressionStrategy::None)
}

/// Stores `sealed` if the lease is still what `expected_etag` says, returning
/// the etag it got -- `None` if someone else's record is there instead.
///
/// [`Backend::put_cas`] doesn't return the etag, so it takes a second request,
/// and by then another process may have taken the lease over (its clock only
/// has to run ahead by the TTL). Adopting that etag would let this holder renew
/// over the new one, both believing they own the table. Hence the comparison,
/// of the sealed bytes because their nonce makes every write distinct: two
/// processes may well be using the same `holder_id`.
///
/// That comparison decides whatever `put_cas` answered: a driver that retried a
/// write whose response got lost finds its own record there, a conflict.
async fn store(backend: &dyn Backend, key: &str, sealed: &[u8], expected_etag: Option<&str>) -> Result<Option<String>> {
    backend.put_cas(key, sealed.to_vec(), expected_etag).await?;
    let (stored, etag) = backend.get(key).await?;
    Ok(etag.filter(|_| stored == sealed))
}

/// A held writer lease. Renew it on a timer; stop writing if renewal fails.
#[derive(Debug, Clone)]
pub struct WriterLease {
    root: String,
    holder_id: String,
    ttl: Duration,
    /// Kept to write it again on every renewal, which replaces the whole record.
    acquired_at_ms: u64,
    /// The etag of the record as this holder last wrote it. Every renewal CASes
    /// against it, so a holder whose lease was taken over discovers it on the
    /// next renewal instead of writing on regardless.
    etag: Option<String>,
    /// What a renewal that failed or was cancelled may have stored after all,
    /// under an etag nobody read. The next one has to find out: against `etag`
    /// it would take this holder's own record for someone else's.
    unconfirmed: Option<Vec<u8>>,
    /// Local clock reading of the last successful renewal — what
    /// [`Self::looks_valid`] answers from, since asking the bucket on every
    /// write is exactly the cost a local WAL exists to avoid.
    renewed_at_ms: u64,
    /// Set once a renewal found someone else's record. Final: whatever this
    /// holder stores after that would be over theirs.
    lost: bool,
}

impl WriterLease {
    /// Takes the lease for `root`, or refuses if someone else holds a live one.
    ///
    /// A lease whose holder stopped renewing for longer than its TTL is taken
    /// over. That is the only way a crashed writer's table ever becomes
    /// writable again, and it is also why the TTL matters: see the module doc
    /// on why this is not a fence.
    pub async fn acquire(
        backend: &dyn Backend,
        cipher: &Cipher,
        root: &str,
        holder_id: &str,
        ttl: Duration,
    ) -> Result<Self> {
        let key = lease_key(root);
        let now = now_ms();
        let (existing, etag) = get_json::<LeaseRecord>(backend, &key, cipher).await?;

        if etag.is_some() {
            // Re-acquiring one's own lease is allowed: a writer restarting
            // after a clean shutdown that failed to release shouldn't have to
            // wait out its own TTL.
            if existing.holder_id != holder_id && !existing.is_expired(now) {
                bail!(
                    "{root} is already being written by {:?} (lease renewed {}ms ago, ttl {}ms) -- \
an LSM table supports one writer; open it read-only to read it",
                    existing.holder_id,
                    now.saturating_sub(existing.renewed_at_ms),
                    existing.ttl_ms
                );
            }
        }

        let record = LeaseRecord {
            holder_id: holder_id.to_string(),
            acquired_at_ms: now,
            renewed_at_ms: now,
            ttl_ms: ttl.as_millis() as u64,
        };
        let sealed = seal(cipher, &key, &record)?;
        // CAS against exactly what was read: if another process acquired in
        // between, this loses rather than overwriting a lease that just went
        // live.
        let Some(new_etag) = store(backend, &key, &sealed, etag.as_deref()).await? else {
            bail!("{root}: lost the race to acquire the writer lease, another process got it first");
        };
        Ok(WriterLease {
            root: root.to_string(),
            holder_id: holder_id.to_string(),
            ttl,
            acquired_at_ms: now,
            etag: Some(new_etag),
            unconfirmed: None,
            renewed_at_ms: now,
            lost: false,
        })
    }

    /// Extends the lease. Errors if it was taken over — at which point the
    /// caller must stop writing, since another process now believes it owns
    /// this table. That is final: [`Self::looks_valid`] is `false` from then on
    /// and every later renewal fails too.
    ///
    /// Any other error (its message doesn't say "lease lost") leaves open
    /// whether the lease was extended. Calling this again settles it.
    pub async fn renew(&mut self, backend: &dyn Backend, cipher: &Cipher) -> Result<()> {
        if self.lost {
            bail!("{}: writer lease lost earlier -- stop writing this table", self.root);
        }
        let key = lease_key(&self.root);
        self.settle_unconfirmed(backend, &key).await?;
        let now = now_ms();
        let record = LeaseRecord {
            holder_id: self.holder_id.clone(),
            acquired_at_ms: self.acquired_at_ms,
            renewed_at_ms: now,
            ttl_ms: self.ttl.as_millis() as u64,
        };
        let sealed = seal(cipher, &key, &record)?;
        // Before the request, so it is kept if this future is dropped too.
        self.unconfirmed = Some(sealed.clone());
        let Some(etag) = store(backend, &key, &sealed, self.etag.as_deref()).await? else {
            // Before asking who has it, which can fail.
            self.lost = true;
            let (current, _etag) = get_json::<LeaseRecord>(backend, &key, cipher).await?;
            bail!(
                "{}: writer lease lost to {:?} -- stop writing this table",
                self.root,
                current.holder_id
            );
        };
        self.etag = Some(etag);
        self.unconfirmed = None;
        self.renewed_at_ms = now;
        Ok(())
    }

    /// Adopts the etag of [`Self::unconfirmed`] if that is what's stored. If it
    /// isn't, the write either never landed or was replaced by another holder,
    /// and renewing against the etag from before it tells which.
    async fn settle_unconfirmed(&mut self, backend: &dyn Backend, key: &str) -> Result<()> {
        let Some(sealed) = &self.unconfirmed else {
            return Ok(());
        };
        // A cache may still hold the record from before that write.
        backend.evict(key);
        let (stored, etag) = backend.get(key).await?;
        if etag.is_some() && stored == *sealed {
            self.etag = etag;
        }
        self.unconfirmed = None;
        Ok(())
    }

    /// Gives the lease up, so another writer doesn't have to wait out the TTL.
    /// Best-effort: a lease that outlives its holder is exactly what the TTL
    /// is for, so a failure is only logged.
    pub async fn release(self, backend: &dyn Backend, cipher: &Cipher) {
        if let Err(error) = self.try_release(backend, cipher).await {
            tracing::warn!(
                target: "s3db::lsm",
                root = self.root,
                cause = %crate::redact::cause(error.as_ref()),
                "couldn't release a writer lease, the next writer has to wait until it expires"
            );
        }
    }

    async fn try_release(&self, backend: &dyn Backend, cipher: &Cipher) -> Result<()> {
        let key = lease_key(&self.root);
        // Against an etag from before the last renewal the delete conflicts,
        // which would look like someone else's lease and leave this one held.
        backend.evict(&key);
        let (current, etag) = get_json::<LeaseRecord>(backend, &key, cipher).await?;
        // Never delete a lease that is no longer ours -- that would hand the
        // table to a third process while the current holder is mid-write. The
        // delete is conditional because it may stop being ours after this read.
        let Some(etag) = etag.filter(|_| current.holder_id == self.holder_id) else {
            return Ok(());
        };
        if backend.delete_cas(&key, &etag).await.is_err() {
            // A driver from before `delete_cas` existed has no conditional
            // delete, but every one has a conditional write.
            let released = seal(cipher, &key, &LeaseRecord::default())?;
            backend.put_cas(&key, released, Some(&etag)).await?;
        }
        Ok(())
    }

    /// Whether this holder still believes the lease is good, from the local
    /// clock and what its last renewal found — no request. What [`Table`](super::Table) checks before
    /// accepting a write, since consulting the bucket per write would undo
    /// the entire reason the WAL is local.
    pub fn looks_valid(&self) -> bool {
        !self.lost && now_ms().saturating_sub(self.renewed_at_ms) <= self.ttl.as_millis() as u64
    }

    /// Whether a renewal found the lease taken over, as opposed to this holder
    /// just being late to renew it.
    pub(super) fn is_lost(&self) -> bool {
        self.lost
    }

    /// The table it was acquired for.
    pub(super) fn root(&self) -> &str {
        &self.root
    }

    pub fn holder_id(&self) -> &str {
        &self.holder_id
    }

    /// Reads whatever lease is stored for `root`, without touching it — for an
    /// operator asking "who is writing this table?".
    pub async fn current(backend: &dyn Backend, cipher: &Cipher, root: &str) -> Result<Option<LeaseRecord>> {
        let (record, etag) = get_json::<LeaseRecord>(backend, &lease_key(root), cipher).await?;
        Ok(etag.filter(|_| record != LeaseRecord::default()).map(|_| record))
    }
}

#[cfg(test)]
#[path = "../../tests/unit/lsm/lease.rs"]
mod tests;
