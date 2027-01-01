//! Which process is allowed to write a [`Table`](super::Table).
//!
//! A `Table` logs a write in its **local** WAL, which may be all it takes to
//! acknowledge it (see [`Acknowledge`](super::Acknowledge)), and
//! holds it in an **in-process** memtable. Both words matter: they are what
//! make a write cheap, and they are also why a second process writing the same
//! table is not a supported configuration.
//!
//! Two writers at once would not merely see stale data. A row's age is decided by
//! the order its SSTable was appended to the manifest, so if A wrote `k=1` and B
//! later `k=2` but A flushed second, A's older value would permanently win. Nothing
//! in the format records when a row was written, so nothing downstream could
//! resolve it.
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
//!   becoming the corruption above. Opening a table to write takes the lease,
//!   or [`WriterAccess::SingleProcess`] to say that no other process will,
//!   which is refused while the bucket shows a live lease, and stops writing at
//!   its next flush if another writer opened the table after all.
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
//! A `holder_id` must be unique per process. A live lease is granted again to
//! the holder id that has it, so that a restarted writer needn't wait out its
//! own TTL, and two processes sharing an id would both get to write. Expiry goes
//! by the clock of the store, or by each host's own on a backend that has none:
//! there, clocks that disagree shorten or stretch the TTL.
//!
//! What keeps the rows in order is therefore not the lease, but opening the table:
//! that stores the new writer in the manifest by CAS, before it acknowledges
//! anything, and every flush and compaction is a CAS of that same manifest. From
//! then on nothing of an earlier writer gets published, however wrong the clocks
//! are, a holder's own set back included. What an earlier one published before is
//! under everything the new one writes.
//!
//! The earlier writer isn't told at once. Until its next flush, compaction or
//! renewal it goes on acknowledging rows into its local log, and then gets an
//! [`ErrorKind::Conflict`](crate::ErrorKind::Conflict). Those rows are in that log
//! and nowhere else. So `ttl` should be comfortably longer than the renewal
//! interval, and a `Conflict` is to be handled, not only logged.
//!
//! A process of v0.7.x takes no part in this: it shuts nobody out when it opens a table,
//! and without a lease nothing shuts it out. Stop them all before opening one with this
//! version.
//!
//! # What a writer that comes back finds
//!
//! Each acquisition is a new *generation*, and so is each
//! [`WriterAccess::SingleProcess`] open. A table opened under one says so in its
//! log, in the lease, and in the manifest of every flush. So once another writer
//! has opened the table:
//!
//! - rows left unflushed in an earlier one's log are refused when it opens the
//!   table again, whether the other one flushed or not: they would replace newer
//!   ones. Flush before releasing. [`Table::read_log`](super::Table::read_log)
//!   returns them.
//! - an earlier one that is still running, unaware, can't publish any more.
//!
//! A generation is the time it was taken at, or one more than the highest that the
//! lease, the log and the manifest remember if that isn't later. So their order is
//! that of the openings, also if the stored lease is deleted by hand. There is no need
//! to: one whose holder is gone can be taken over once it expires. And a
//! `SingleProcess` handle takes it for having been replaced, and stops at its next
//! flush.

use crate::backend::{Backend, Cas};
use crate::cipher::{Cipher, CompressionStrategy};
use crate::clock;
use crate::doubt::or_look_again;
use crate::nesting::{ENTRY_SUFFIX, may_create, may_nest};
use crate::payload::{get_record_or_default, open_record};
use crate::record_format::RecordFormat;
use crate::store_clock::{now_ms, now_to_compare_ms};
use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

/// How often a write of the lease starts over because the record was only sealed
/// again, which happens once for each time the key is rotated.
const MAX_STORE_ATTEMPTS: usize = 4;

fn lease_key(root: &str) -> String {
    format!("{root}/WRITER-LEASE.json")
}

/// For a table without a stored lease, which is new unless it has a manifest: up to
/// v0.7.1 there was no lease without [`WriterAccess::Leased`].
///
/// # Errors
///
/// A new one is refused where the store would leave its objects out of its listings, see
/// [`crate::nesting`].
async fn ensure_creatable(backend: &dyn Backend, root: &str) -> Result<()> {
    if may_nest(root, "", ENTRY_SUFFIX) {
        let _ = may_create(backend, &super::manifest::manifest_key(root))
            .await
            .with_context(|| format!("{root}: can't create a table with this root"))?;
    }
    Ok(())
}

/// The stored lease. Deliberately in the table's own prefix rather than under
/// `.conf/`: it belongs to this table the same way its `MANIFEST.json` does,
/// and a table copied or backed up should carry it (or visibly not).
///
/// A released one stays, held by nobody and long expired, because the next
/// holder needs its generation. [`WriterAccess::SingleProcess`] leaves the same,
/// with its own generation. Versions that don't know that take it over like
/// any expired lease, and start the generations over.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct LeaseRecord {
    /// See [`crate::RecordFormat`].
    #[serde(default)]
    pub format: RecordFormat,
    /// Whoever the caller says it is — a hostname, a pod name, a uuid. Only
    /// ever compared for equality and shown in errors, so its shape is the
    /// caller's business.
    pub holder_id: String,
    /// When the holder took the lease. Renewing it doesn't change this.
    pub acquired_at_ms: u64,
    pub renewed_at_ms: u64,
    pub ttl_ms: u64,
    /// Which acquisition of the lease this is: the time of it in milliseconds, or
    /// one more than the last one the lease or the table remembers if that isn't
    /// later. Survives the release.
    #[serde(default)]
    pub generation: u64,
    /// The last [`Self::generation`] whose holder opened the table to write. Rows
    /// logged under an earlier one are older than whatever that holder wrote.
    #[serde(default)]
    pub last_opened: u64,
    /// Drawn for each acquisition, and in every record its holder writes. It is
    /// how that one knows its own record once [`crate::key_rotation::reencrypt`]
    /// has sealed it again, which changes its bytes and its etag. Two processes may
    /// share all the rest. All zeros in a record of v0.7.x.
    #[serde(default)]
    acquisition_id: [u8; 16],
}

impl LeaseRecord {
    /// What this lease leaves behind when it is given up.
    fn released(&self) -> Self {
        LeaseRecord {
            generation: self.generation,
            last_opened: self.last_opened,
            acquisition_id: self.acquisition_id,
            ..LeaseRecord::default()
        }
    }

    /// The generation of whoever acquires the lease after this.
    fn next_generation(&self, now: u64) -> u64 {
        now.max(self.generation.saturating_add(1))
    }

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

fn new_acquisition_id() -> Result<[u8; 16]> {
    let mut id = [0; 16];
    getrandom::fill(&mut id).context("generating a lease id")?;
    Ok(id)
}

/// Stores `record` if the lease is still what `expected_etag` says, and returns
/// the object there afterwards. Whose it is, the caller has to look at.
///
/// [`Backend::put_cas`] doesn't return the etag, so it takes a second request,
/// and by then another process may have taken the lease over (its clock only
/// has to run ahead by the TTL). Adopting that etag would let this holder renew
/// over the new one, both believing they own the table.
///
/// What is there decides, whatever `put_cas` answered: a driver that retried a
/// write whose response got lost finds its own record there, a conflict.
async fn store(
    backend: &dyn Backend,
    cipher: &Cipher,
    key: &str,
    record: &LeaseRecord,
    expected_etag: Option<&str>,
) -> Result<(Vec<u8>, Option<String>)> {
    let _ = or_look_again(backend.put_cas(key, seal(cipher, key, record)?, expected_etag).await)?;
    backend.get_uncached(key).await
}

/// What keeps a second writer off a [`Table`](super::Table): what
/// [`Table::open`](super::Table::open) asks for, since nothing else can tell.
#[derive(Debug)]
#[non_exhaustive]
pub enum WriterAccess {
    /// This process holds the table's lease, and any other one that asks for it
    /// is refused.
    Leased(WriterLease),
    /// Only for a table that no other process writes. Needs no renewal, and so
    /// keeps nobody out: the last writer to open the table has it.
    ///
    /// Opening fails while the stored lease is live, whoever holds it, or if it
    /// can't be read. So a process that used a lease and didn't release it has to
    /// wait out its TTL before it can open the table this way. A process that
    /// opened it this way and died leaves nothing to wait for.
    ///
    /// Opening also records that this writer had the table. If another one opens
    /// it afterwards, with a lease or like this, the earlier handle finds out at
    /// its next [`Table::flush`](super::Table::flush) or
    /// [`Table::renew_lease`](super::Table::renew_lease), which fails with an
    /// [`ErrorKind::Conflict`](crate::ErrorKind::Conflict) and publishes nothing;
    /// it refuses every write from then on. Rows it acknowledged since its last
    /// flush stay in its log, which no longer opens:
    /// [`Table::read_log`](super::Table::read_log) returns them.
    SingleProcess,
}

/// The last generation whose writer opened the table, as the bucket has it now:
/// how one that renews nothing learns that it was replaced.
pub(super) async fn stored_last_opened(backend: &dyn Backend, cipher: &Cipher, root: &str) -> Result<u64> {
    let (record, _) = get_record_or_default::<LeaseRecord>(backend, &lease_key(root), cipher)
        .await
        .with_context(|| format!("{root}: couldn't tell whether another writer has opened the table"))?;
    Ok(record.last_opened)
}

/// A held writer lease. Renew it on a timer; stop writing if renewal fails.
///
/// Not `Clone`: a copy renewed apart from the one a table was opened with leaves
/// that one behind, and the table stops writing. Once the table has it,
/// [`Table::renew_lease`](super::Table::renew_lease) and
/// [`Table::release_lease`](super::Table::release_lease) are how to reach it.
#[derive(Debug)]
pub struct WriterLease {
    root: String,
    holder_id: String,
    ttl: Duration,
    /// Kept to write it again on every renewal, which replaces the whole record.
    acquired_at_ms: u64,
    /// The etag of the record as this holder last found it. Every renewal CASes
    /// against it, so a holder whose lease was taken over discovers it on the
    /// next renewal instead of writing on regardless. It may be out of date with
    /// the lease still held: a renewal that failed or was cancelled may have been
    /// stored after all, and the record may have been sealed again.
    etag: String,
    /// Local clock reading of the last successful renewal — what
    /// [`Self::looks_valid`] answers from, since asking the bucket on every
    /// write is exactly the cost a local WAL exists to avoid.
    renewed_at_ms: u64,
    /// The same renewal by the clock of the store, for the record, which other
    /// hosts read. Kept apart: how far the clocks are from each other may only
    /// be learned after this.
    stored_renewed_at_ms: u64,
    /// Set once a renewal found someone else's record. Final: whatever this
    /// holder stores after that would be over theirs.
    lost: bool,
    /// See [`LeaseRecord`], for this and the next two.
    generation: u64,
    last_opened: u64,
    acquisition_id: [u8; 16],
    /// Shared with what [`Self::to_renew`] makes.
    is_released: Arc<AtomicBool>,
}

impl WriterLease {
    /// Takes the lease for `root`, or refuses if someone else holds a live one.
    ///
    /// A lease whose holder stopped renewing for longer than its TTL is taken
    /// over. That is the only way a crashed writer's table ever becomes
    /// writable again, and it is also why the TTL matters: see the module doc
    /// on why this is not a fence.
    ///
    /// # Errors
    ///
    /// Besides a live lease of someone else, [`ErrorKind::Refused`](crate::ErrorKind::Refused)
    /// for a new table with a `root` that [`Table::open`](super::Table::open) refuses.
    pub async fn acquire(
        backend: &dyn Backend,
        cipher: &Cipher,
        root: &str,
        holder_id: &str,
        ttl: Duration,
    ) -> Result<Self> {
        let key = lease_key(root);
        // Before anything else, as the lease counts from here.
        let renewed_at_ms = clock::now_ms();
        let now = now_ms(backend).await;
        // A cache may hold a lease since released, or none since taken, and the
        // refusal or the CAS below would rest on it.
        let (existing, etag) = get_record_or_default::<LeaseRecord>(backend, &key, cipher).await?;

        if etag.is_some() {
            // Re-acquiring one's own lease is allowed: a writer restarting
            // after a clean shutdown that failed to release shouldn't have to
            // wait out its own TTL.
            if existing.holder_id != holder_id && !existing.is_expired(now_to_compare_ms(backend).await) {
                crate::error::fail!(
                    Conflict,
                    "{root} is already being written by {:?} (lease renewed {}ms ago, ttl {}ms) -- \
an LSM table supports one writer; open it read-only to read it",
                    existing.holder_id,
                    now.saturating_sub(existing.renewed_at_ms),
                    existing.ttl_ms
                );
            }
        } else {
            ensure_creatable(backend, root).await?;
        }

        let record = LeaseRecord {
            format: RecordFormat::CURRENT,
            holder_id: holder_id.to_string(),
            acquired_at_ms: now,
            renewed_at_ms: now,
            ttl_ms: ttl.as_millis() as u64,
            generation: existing.next_generation(now),
            last_opened: existing.last_opened,
            acquisition_id: new_acquisition_id()?,
        };
        Self::take(backend, cipher, root, record, (ttl, renewed_at_ms), (existing, etag)).await
    }

    /// Takes a generation for [`WriterAccess::SingleProcess`], or refuses if
    /// someone holds a live lease.
    ///
    /// What it stores is an expired lease held by nobody, because nothing will
    /// renew it: it can't keep the next writer out. It is only for opening the
    /// table, which records that it did.
    pub(super) async fn claim(backend: &dyn Backend, cipher: &Cipher, root: &str) -> Result<Self> {
        // A cache may still say there is none, from before another process took it.
        let (existing, etag) = get_record_or_default::<LeaseRecord>(backend, &lease_key(root), cipher)
            .await
            .with_context(|| format!("{root}: couldn't tell whether the writer lease is held"))?;
        if etag.is_none() {
            ensure_creatable(backend, root).await?;
        }
        let now = now_ms(backend).await;
        if etag.is_some() && !existing.is_expired(now_to_compare_ms(backend).await) {
            crate::error::fail!(
                Conflict,
                "{root} is being written by {:?}, which holds the writer lease (renewed {}ms ago, ttl {}ms) -- \
it can't be opened as the only writer; open it read-only to read it",
                existing.holder_id,
                now.saturating_sub(existing.renewed_at_ms),
                existing.ttl_ms
            );
        }
        let record = LeaseRecord {
            generation: existing.next_generation(now),
            last_opened: existing.last_opened,
            acquisition_id: new_acquisition_id()?,
            ..LeaseRecord::default()
        };
        Self::take(backend, cipher, root, record, (Duration::ZERO, 0), (existing, etag)).await
    }

    /// Stores `record` in place of `existing`: if another process acquired in
    /// between, this loses rather than overwriting a lease that just went live.
    async fn take(
        backend: &dyn Backend,
        cipher: &Cipher,
        root: &str,
        record: LeaseRecord,
        (ttl, renewed_at_ms): (Duration, u64),
        (existing, mut expected_etag): (LeaseRecord, Option<String>),
    ) -> Result<Self> {
        let key = lease_key(root);
        for _ in 0..MAX_STORE_ATTEMPTS {
            let object = store(backend, cipher, &key, &record, expected_etag.as_deref()).await?;
            let (stored, etag) = open_record::<LeaseRecord>(&key, object, cipher)?;
            if let Some(etag) = etag.clone().filter(|_| stored.acquisition_id == record.acquisition_id) {
                return Ok(WriterLease {
                    root: root.to_string(),
                    holder_id: record.holder_id,
                    ttl,
                    acquired_at_ms: record.acquired_at_ms,
                    etag,
                    renewed_at_ms,
                    stored_renewed_at_ms: record.renewed_at_ms,
                    lost: false,
                    generation: record.generation,
                    last_opened: record.last_opened,
                    acquisition_id: record.acquisition_id,
                    is_released: Arc::default(),
                });
            }
            // The one this was going to replace, only sealed again. Anyone who took
            // it has another id, and a holder that came back renewed it later.
            if stored != existing {
                break;
            }
            expected_etag = etag;
        }
        crate::error::fail!(
            Conflict,
            "{root}: lost the race to acquire the writer lease, another process got it first"
        );
    }

    /// Extends the lease. Errors if it was taken over — at which point the
    /// caller must stop writing, since another process now believes it owns
    /// this table. That is final: [`Self::looks_valid`] is `false` from then on
    /// and every later renewal fails too.
    ///
    /// That error is an [`ErrorKind::Conflict`](crate::ErrorKind::Conflict). Any
    /// other ([`ErrorKind::Unconfirmed`](crate::ErrorKind::Unconfirmed) when the
    /// record kept changing) leaves open whether the lease was extended; calling this again
    /// settles it.
    pub async fn renew(&mut self, backend: &dyn Backend, cipher: &Cipher) -> Result<()> {
        if self.lost {
            crate::error::fail!(
                Conflict,
                "{}: writer lease lost earlier -- stop writing this table",
                self.root
            );
        }
        let renewed_at_ms = clock::now_ms();
        let now = now_ms(backend).await;
        self.write_record(backend, cipher, now).await?;
        self.renewed_at_ms = renewed_at_ms;
        self.stored_renewed_at_ms = now;
        Ok(())
    }

    /// A copy to [`Self::renew`], and then for [`Self::take_from`]. For a table, whose writes look at the lease meanwhile,
    /// and which releases it whatever becomes of the renewal.
    pub(super) fn to_renew(&self) -> Self {
        WriterLease {
            root: self.root.clone(),
            holder_id: self.holder_id.clone(),
            etag: self.etag.clone(),
            is_released: Arc::clone(&self.is_released),
            ..*self
        }
    }

    /// Takes over what a renewal found, which may not be the last one: that has only a later time.
    pub(super) fn take_from(&mut self, renewed: Self) {
        self.etag = renewed.etag;
        self.renewed_at_ms = self.renewed_at_ms.max(renewed.renewed_at_ms);
        self.stored_renewed_at_ms = self.stored_renewed_at_ms.max(renewed.stored_renewed_at_ms);
        self.lost |= renewed.lost;
    }

    /// Moves this lease past every generation the table remembers, up to
    /// `latest`, and returns its own. They can be ahead of it when someone deleted
    /// the stored lease, or a version without generations rewrote it, and this
    /// host's clock is behind that of an earlier writer.
    pub(super) fn outrank(&mut self, latest: u64) -> u64 {
        self.generation = self.generation.max(latest.saturating_add(1));
        self.generation
    }

    /// The last generation under which the table was opened to write, before
    /// this lease's own.
    pub(super) fn last_opened(&self) -> u64 {
        self.last_opened
    }

    /// Records that the table is now open to write under this lease. Fails if it
    /// was taken over. Doesn't extend it, so that opening a table is no
    /// substitute for renewing.
    pub(super) async fn record_opened(&mut self, backend: &dyn Backend, cipher: &Cipher) -> Result<()> {
        self.last_opened = self.generation;
        self.write_record(backend, cipher, self.stored_renewed_at_ms).await
    }

    /// What this holder stores, as of its last renewal.
    fn record(&self) -> LeaseRecord {
        LeaseRecord {
            format: RecordFormat::CURRENT,
            holder_id: self.holder_id.clone(),
            acquired_at_ms: self.acquired_at_ms,
            renewed_at_ms: self.stored_renewed_at_ms,
            ttl_ms: self.ttl.as_millis() as u64,
            generation: self.generation,
            last_opened: self.last_opened,
            acquisition_id: self.acquisition_id,
        }
    }

    /// Replaces this holder's own record.
    async fn write_record(&mut self, backend: &dyn Backend, cipher: &Cipher, renewed_at_ms: u64) -> Result<()> {
        let key = lease_key(&self.root);
        let mut record = LeaseRecord {
            renewed_at_ms,
            ..self.record()
        };
        for _ in 0..MAX_STORE_ATTEMPTS {
            // The record given up keeps the id of this acquisition, so nothing else would tell a renewal that was left
            // halfway meanwhile. If it is given up after this, that changes the etag.
            crate::error::check!(
                Conflict,
                !self.is_released.load(Ordering::Acquire),
                "{}: the writer lease was released while it was being renewed",
                self.root
            );
            let object = store(backend, cipher, &key, &record, Some(&self.etag)).await?;
            // Set until the record there turns out to be this holder's: one that
            // can't be read isn't.
            self.lost = true;
            let (stored, etag) = open_record::<LeaseRecord>(&key, object, cipher)?;
            let Some(etag) = etag.filter(|_| stored.acquisition_id == self.acquisition_id) else {
                crate::error::fail!(
                    Conflict,
                    "{}: writer lease lost to {:?} -- stop writing this table",
                    self.root,
                    stored.holder_id
                );
            };
            self.lost = false;
            self.etag = etag;
            // Another renewal of this holder may have got there first, for longer.
            record.renewed_at_ms = record.renewed_at_ms.max(stored.renewed_at_ms);
            if stored == record {
                return Ok(());
            }
        }
        // Not lost, so not a `Conflict`: whether it was extended is what stays open.
        crate::error::fail!(
            Unconfirmed,
            "{}: the writer lease kept changing while it was being renewed, though nobody took it -- renew it again",
            self.root
        );
    }

    /// Gives the lease up, so another writer doesn't have to wait out the TTL.
    /// Best-effort: a lease that outlives its holder is exactly what the TTL
    /// is for, so a failure is only logged.
    pub async fn release(mut self, backend: &dyn Backend, cipher: &Cipher) {
        if let Err(error) = self.try_release(backend, cipher).await {
            tracing::warn!(
                target: "s3db::lsm",
                root = self.root,
                cause = %crate::redact::cause(error.as_ref()),
                "couldn't release a writer lease, the next writer has to wait until it expires"
            );
        }
    }

    /// Recognises its own record by the id it drew, not by holder: a restarted
    /// process has the id of the one it replaced, and freeing its lease would hand
    /// the table to a third one while it writes.
    ///
    /// Written over and not deleted: see [`LeaseRecord`].
    async fn try_release(&mut self, backend: &dyn Backend, cipher: &Cipher) -> Result<()> {
        self.is_released.store(true, Ordering::Release);
        let key = lease_key(&self.root);
        let released = self.record().released();
        for _ in 0..MAX_STORE_ATTEMPTS {
            let sealed = seal(cipher, &key, &released)?;
            if backend.put_cas(&key, sealed, Some(&self.etag)).await? == Cas::Ok {
                return Ok(());
            }
            let (stored, etag) = get_record_or_default::<LeaseRecord>(backend, &key, cipher).await?;
            match etag {
                Some(etag) if stored.acquisition_id == self.acquisition_id && stored != released => self.etag = etag,
                // Someone else's, or released by a request reported as a conflict.
                _ => return Ok(()),
            }
        }
        anyhow::bail!(
            "{}: the writer lease kept changing while it was being released",
            self.root
        )
    }

    /// Whether this holder still believes the lease is good, from the local
    /// clock and what its last renewal found — no request. What
    /// [`Table`](super::Table) checks before accepting a write, since consulting
    /// the bucket per write would undo the entire reason the WAL is local.
    pub fn looks_valid(&self) -> bool {
        !self.lost && clock::now_ms().saturating_sub(self.renewed_at_ms) <= self.ttl.as_millis() as u64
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

    /// For when the table itself shows that a later holder has written it.
    pub(super) fn lose(&mut self) {
        self.lost = true;
    }

    pub fn holder_id(&self) -> &str {
        &self.holder_id
    }

    /// Reads whatever lease is stored for `root`, without touching it — for an
    /// operator asking "who is writing this table?".
    pub async fn current(backend: &dyn Backend, cipher: &Cipher, root: &str) -> Result<Option<LeaseRecord>> {
        // Asked about a lease other processes replace, which no cache hears of.
        let (record, etag) = get_record_or_default::<LeaseRecord>(backend, &lease_key(root), cipher).await?;
        Ok(etag.filter(|_| record != record.released()).map(|_| record))
    }
}

#[cfg(test)]
#[path = "../../tests/unit/lsm/lease.rs"]
mod tests;
