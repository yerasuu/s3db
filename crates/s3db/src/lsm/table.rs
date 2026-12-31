//! [`Table`]: the handle a caller actually holds — wires [`Wal`], [`Memtable`],
//! [`sstable`], and [`super::manifest`] together into "write acks fast,
//! flush produces one immutable object and records it," plus the read path
//! that makes a flushed row findable again: memtable first (always
//! freshest), then the rows a flush is still publishing, then the
//! manifest's SSTables newest-to-oldest, each one's bloom filter and block
//! index fetched and searched via targeted
//! [`crate::backend::Backend::get_range`] calls rather than the whole
//! object.

use super::acknowledge::{Acknowledge, Progress, Ticket};
use super::compactor::{self, CompactionReport};
use super::halfway::{self, Holder};
use super::lease::{WriterAccess, WriterLease, stored_last_opened};
use super::manifest::{self, Generation, Manifest, ManifestEntry};
use super::memtable::{MemValue, Memtable};
use super::value::{Schema, Value};
use super::wal::{LogSize, RecoveredWal, SalvagedLog, Wal, WalLock};
use super::{LsmKey, query, sstable, typed_block};
use crate::backend::{Backend, Cas};
use crate::blocking::{self, Reach};
use crate::cipher::Cipher;
use crate::error::ErrorKind;
use crate::naming::validate_table_root;
use crate::permits::Permits;
use crate::pulse::{GivenUp, Pulse};
use crate::store_clock::now_ms;
use anyhow::{Context, Result};
use futures::FutureExt;
use std::collections::BTreeMap;
use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

/// 4 MiB — big enough that flushing doesn't dominate write cost, small
/// enough that a crash's un-flushed tail (bounded by this, since the WAL
/// only ever holds what's since the last flush) replays quickly on restart.
/// Not load-bearing beyond "a reasonable default": [`TableConfig::with_flush_threshold_bytes`]
/// overrides it per table.
const DEFAULT_FLUSH_THRESHOLD_BYTES: usize = 4 * 1024 * 1024;
/// The least that [`TableConfig::max_unflushed_bytes`] is if it isn't given.
const DEFAULT_MAX_UNFLUSHED_BYTES: usize = 64 * 1024 * 1024;
/// And how many times the threshold it is if that is more: with less, a table that has a large
/// one would have its writes wait before a flush is even due.
const DEFAULT_MAX_UNFLUSHED_THRESHOLDS: usize = 4;
/// How many times [`TableConfig::max_unflushed_bytes`] the log may take on disk. A row takes less in
/// it than what is counted for it in memory, so only rows written over again get it anywhere near.
/// More than once, because disk is cheaper than memory: a table that keeps changing the same rows
/// can go on for that much longer without the bucket, or without anybody flushing it.
const MAX_LOG_LIMITS: u64 = 4;
/// Rows per SSTable block. Small enough that a targeted `get_range` (phase
/// 2) fetches a modest amount of wasted surrounding data, large enough that
/// the block index and per-block framing overhead stay a small fraction of
/// the object.
const DEFAULT_ROWS_PER_BLOCK: usize = 500;
/// Longest key a row can be written under. The manifest, a single object of
/// limited size, records two keys per SSTable, and every block's index entry two
/// more. A longer key an older version accepted can still be read and deleted.
pub(super) const MAX_KEY_BYTES: usize = 4 * 1024;
/// Bounded, not infinite: a flush losing to other manifest updates forever
/// would mean something is fundamentally wrong (two writers on a table meant
/// to have one), not a transient blip worth retrying forever.
const MAX_PUBLISH_ATTEMPTS: u32 = 10;
/// How often a scan reads the manifest again because a flush began meanwhile, before it
/// has the next one wait. A flush takes longer than that read, so the first retry nearly
/// always does.
const FREE_SNAPSHOT_ATTEMPTS: u32 = 3;
/// All the permits of [`Table::drain_gate`].
const WHOLE: usize = 1 << 20;

#[non_exhaustive]
pub struct TableConfig {
    pub backend: Arc<dyn Backend>,
    pub cipher: Cipher,
    /// This table's own key prefix in the bucket — every SSTable this table
    /// flushes lives under `{root}/sst/...`, so two tables never collide
    /// even sharing one bucket. [`Table::open`] refuses one that is empty or has
    /// an empty, `.` or `..` component; [`Table::open_read_only`] takes any, for
    /// what an older version stored under such a root.
    pub root: String,
    /// Local file this table's WAL lives at. Caller-chosen, no derived
    /// default (see `crate::config`'s "explicit config, no inference"
    /// convention already used throughout this crate) — and deliberately
    /// per-table, since two tables sharing one WAL file would interleave
    /// their records with no way to tell them apart on replay.
    pub wal_path: PathBuf,
    /// How much there has to be to flush for [`Table::should_flush`] to say so. It holds back
    /// no write: [`Self::max_unflushed_bytes`] does.
    pub flush_threshold_bytes: usize,
    /// How much memory the rows that aren't flushed may take, those that a flush is
    /// publishing included. Each counts its key, its value and about a hundred bytes more.
    ///
    /// A write that finds this much taken has the rows flushed before it is logged, or waits
    /// for the flush under way. If that fails, so does the write, with
    /// [`ErrorKind::Overloaded`] and nothing logged. Writes logged before keep their place, and
    /// stay as acknowledged as they were. The rows can go beyond it by the last one to get in,
    /// and rows that the log had when the table was opened are all there. Deleting a row that
    /// isn't flushed always gets in.
    ///
    /// The local log holds every write since the last flush, also the ones to a row that was
    /// written over since, and may take four times this on disk. A write that finds it at that is
    /// treated the same, and a flush is due from once this much on. Trying a failed flush again
    /// may take as much disk again for a moment.
    ///
    /// `None` (the default): 64 MiB, or four times [`Self::flush_threshold_bytes`] if that is
    /// more. [`Table::open`] refuses `Some(0)`.
    pub max_unflushed_bytes: Option<usize>,
    /// Rows a block of an SSTable holds at most. Large rows make it fewer: a
    /// block is also cut at about 1 MiB.
    pub rows_per_block: usize,
    /// `None` (the default): rows are opaque bytes in, opaque bytes out --
    /// [`Table::put`]/[`Table::get`]. `Some`: every block this table
    /// flushes is columnar-encoded against this exact schema (phase 4, see
    /// `crate::lsm::typed_block`'s module doc), and rows go through
    /// [`Table::put_typed`]/[`Table::get_typed`] instead. Fixed for this
    /// table's lifetime once [`Table::open`] is called -- there's no
    /// migration path for changing a table's schema after rows already
    /// exist under it, any more than there's one for retroactively
    /// re-encoding old blocks.
    pub schema: Option<Schema>,
    /// `false` (the default): [`Table::open`] refuses a local log that has lost
    /// acknowledged records at its end, so that nobody carries on without
    /// noticing. `true`: it opens with the rows that are left and logs a warning;
    /// what was lost is gone from the next write on. For a disk or a VM that
    /// confirms writes it doesn't keep, where a power cut would otherwise keep
    /// the table closed until the log is moved away. Damage before the end of the
    /// log is refused either way.
    pub accept_lost_records: bool,
}

impl TableConfig {
    pub fn new(backend: Arc<dyn Backend>, cipher: Cipher, root: impl Into<String>, wal_path: PathBuf) -> Self {
        TableConfig {
            backend,
            cipher,
            root: root.into(),
            wal_path,
            flush_threshold_bytes: DEFAULT_FLUSH_THRESHOLD_BYTES,
            max_unflushed_bytes: None,
            rows_per_block: DEFAULT_ROWS_PER_BLOCK,
            schema: None,
            accept_lost_records: false,
        }
    }

    /// Sets [`Self::accept_lost_records`].
    #[must_use]
    pub fn accepting_lost_records(mut self) -> Self {
        self.accept_lost_records = true;
        self
    }

    pub fn with_flush_threshold_bytes(mut self, bytes: usize) -> Self {
        self.flush_threshold_bytes = bytes;
        self
    }

    /// Sets [`Self::max_unflushed_bytes`].
    #[must_use]
    pub fn with_max_unflushed_bytes(mut self, bytes: usize) -> Self {
        self.max_unflushed_bytes = Some(bytes);
        self
    }

    fn unflushed_limit(&self) -> usize {
        self.max_unflushed_bytes.unwrap_or_else(|| {
            self.flush_threshold_bytes
                .saturating_mul(DEFAULT_MAX_UNFLUSHED_THRESHOLDS)
                .max(DEFAULT_MAX_UNFLUSHED_BYTES)
        })
    }

    pub fn with_rows_per_block(mut self, rows: usize) -> Self {
        self.rows_per_block = rows;
        self
    }

    pub fn with_schema(mut self, schema: Schema) -> Self {
        self.schema = Some(schema);
        self
    }
}

/// What [`Table::flush`] hands back — everything a manifest entry (phase 2)
/// needs to record about the SSTable it just wrote, without re-parsing the
/// object.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct FlushedSSTable {
    pub key: String,
    pub min_key: LsmKey,
    pub max_key: LsmKey,
    pub row_count: usize,
    pub byte_len: u64,
    pub footer_len: u64,
}

/// What [`Table::read_log`] found.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct LogContents {
    /// The last write of each key in the log. A [`MemValue::Tombstone`] is a
    /// delete, for [`Table::delete`]. A [`MemValue::Put`] holds the bytes that
    /// [`Table::put`] takes, also in a table with a schema.
    pub rows: BTreeMap<LsmKey, MemValue>,
    /// How much of the end of the log isn't a whole record. A crash during a write
    /// leaves some, and nobody was told that write had landed: that is all there is
    /// to it if `missing_records` is zero. In a log begun by v0.7.x or older, which
    /// doesn't count its records, it may also be all that is left of acknowledged
    /// rows. Doesn't count what [`Table::open`] already found damaged in the rows a
    /// flush had set aside: that file is kept as `<wal_path>.damaged-<n>`.
    pub unreadable_bytes: u64,
    /// How many acknowledged writes the end of the log has lost, some of which may
    /// be the table's own notes and not rows. The file was cut short, or the disk
    /// dropped what it had confirmed, and any row here may have been replaced or
    /// deleted by one of them.
    ///
    /// Always zero in a log begun by v0.7.x or older, until a flush starts a new
    /// one. Can't tell the loss of only the very last write if the power also
    /// went right after it, nor of a file emptied, deleted or replaced by an older
    /// copy.
    pub missing_records: u64,
}

/// `start <= key < end`, `None` for no bound.
pub(super) type KeyRange<'a> = (Option<&'a [u8]>, Option<&'a [u8]>);

/// The unflushed rows and how far flushing them is.
struct State {
    memtable: Memtable,
    /// Rows a [`Table::flush`] took out of `memtable` and hasn't recorded in
    /// the manifest yet: acknowledged, and until then found nowhere else a
    /// read looks. Older than anything in `memtable`. A flush that fails or is
    /// cancelled leaves them here for the next one to take along.
    flushing: Option<Arc<Memtable>>,
    /// What the log names as the flush of `flushing`.
    flushing_as: Generation,
    /// As the last job on the log left it.
    log: LogSize,
    progress: Progress,
}

/// What a flush took out of the memtable, to publish.
struct Drained {
    rows: Arc<Memtable>,
    /// What the log already names as the flush of these rows.
    generation: Generation,
    /// [`Progress::drains`] with this one.
    number: u64,
}

/// What became of a write that was to be logged.
enum Logged {
    Done(Ticket),
    /// Nothing was: there are too many rows waiting for a flush. The write is given back, with
    /// [`Progress::failures`] by then.
    NoRoom(LsmKey, MemValue, u64),
}

/// How much there can be before a flush has to make room.
#[derive(Clone, Copy)]
struct Limits {
    /// See [`TableConfig::max_unflushed_bytes`].
    held_bytes: usize,
    /// All the files of the log together.
    log_bytes: u64,
}

impl Limits {
    fn of(config: &TableConfig) -> Self {
        let held_bytes = config.unflushed_limit();
        Limits {
            held_bytes,
            log_bytes: (held_bytes as u64).saturating_mul(MAX_LOG_LIMITS),
        }
    }
}

/// What a scan merges, all of it from one moment.
struct Snapshot {
    manifest: Manifest,
    /// Newer than anything the manifest lists.
    unflushed: Vec<(LsmKey, MemValue)>,
}

impl State {
    fn get(&self, key: &[u8]) -> Option<&MemValue> {
        self.memtable
            .get(key)
            .or_else(|| self.flushing.as_ref().and_then(|flushing| flushing.get(key)))
    }

    fn range(&self, start: Option<&[u8]>, end: Option<&[u8]>) -> BTreeMap<LsmKey, MemValue> {
        let older = self.flushing.iter().flat_map(|flushing| flushing.range(start, end));
        older.chain(self.memtable.range(start, end)).collect()
    }

    fn held_bytes(&self) -> usize {
        let flushing = self.flushing.as_ref().map_or(0, |flushing| flushing.held_bytes());
        self.memtable.held_bytes() + flushing
    }

    fn has_rows(&self) -> bool {
        !self.memtable.is_empty() || self.flushing.is_some()
    }

    /// Never without rows: no flush would make the log any smaller, and the writes would wait for
    /// one forever.
    fn is_log_full(&self, limits: Limits) -> bool {
        self.has_rows() && self.log.current.saturating_add(self.log.rotated) >= limits.log_bytes
    }

    fn is_full(&self, limits: Limits) -> bool {
        self.held_bytes() >= limits.held_bytes || self.is_log_full(limits)
    }

    /// Whether the write can go in.
    ///
    /// The delete of an unflushed row always can: of one that no flush can encode, it is the way
    /// out for a table that they all fail for. It is one more entry if a flush has the row, but
    /// there can only be one for each of those. In the log it is one more each time, so with that
    /// full a row already deleted doesn't count.
    fn has_room(&self, key: &[u8], value: &MemValue, limits: Limits) -> bool {
        if !self.is_full(limits) {
            return true;
        }
        *value == MemValue::Tombstone
            && match self.get(key) {
                Some(MemValue::Put(_)) => true,
                Some(MemValue::Tombstone) => !self.is_log_full(limits),
                None => false,
            }
    }

    /// Puts rows a flush never published back in the memtable, except those a
    /// newer write superseded.
    fn restore_flushing(&mut self) {
        let Some(flushing) = self.flushing.take() else {
            return;
        };
        let older = Arc::try_unwrap(flushing).map_or_else(|shared| shared.entries().clone(), Memtable::into_entries);
        self.memtable.merge_older(older);
    }
}

pub struct Table {
    backend: Arc<dyn Backend>,
    cipher: Cipher,
    root: String,
    flush_threshold_bytes: usize,
    limits: Limits,
    rows_per_block: usize,
    schema: Option<Schema>,
    /// `None` in a read-only table: there is nothing to log, and creating a
    /// WAL file in a reader would be the first step towards it accidentally
    /// becoming a second writer.
    ///
    /// Only jobs lock it, for all that they do to the log and to `state` with it: they get to
    /// their end, and a future may be left halfway for good with whatever it has.
    log: Arc<Mutex<Option<Wal>>>,
    /// Whose turn it is for `log`. A place in here keeps nobody safe, see [`crate::permits`].
    log_turns: Permits,
    /// Never locked for longer than it takes to look, or to change something in memory. Changes
    /// that go with one in the log are made with that locked.
    state: Arc<Mutex<State>>,
    /// Set by [`Table::open_read_only`]. Every write path checks it.
    read_only: bool,
    acknowledge: Acknowledge,
    /// Behind a `Mutex` rather than plain, so [`Table::release_lease`] and
    /// [`Table::renew_lease`] can move the lease through a `&self` — which is
    /// how every other method here is called. Never locked during a request.
    lease: Mutex<LeaseState>,
    /// So that a release waits for a renewal under way, and they don't get in each other's.
    renewal_turns: Permits,
    /// Has one [`Self::flush`] at a time, network I/O included. That is all
    /// this does: whoever has the turn loses it if nobody goes on with its call
    /// (see [`crate::permits`]), and somebody may do so after the next one has begun.
    ///
    /// [`Wal::rotate`] always renames to the same fixed `.rotating` sibling
    /// name, and the next one folds what it finds there into the log. So the rows of
    /// a flush are only its own to publish, and the rotated file to remove, for as long as
    /// no other one has taken them along: see [`Self::ensure_latest_drain`].
    flush_turns: Permits,
    /// All of it for a flush while it takes the rows out of the memtable, and one permit
    /// for a scan that needs none to do so while it reads the manifest.
    drain_gate: Permits,
    /// [`Generation::flushes`] of the manifest as this handle last left it, or
    /// found it when it opened.
    flushes: AtomicU64,
    /// [`Generation::writer`] of what this handle writes.
    writer: u64,
}

/// This handle's relationship to a [`WriterLease`].
///
/// `Unleased` and `Released` are deliberately different states, not one
/// `Option::None`: the first means the table was opened with
/// [`WriterAccess::SingleProcess`], so it may write until it finds that another
/// writer opened the table, and the second means this handle gave up the right to
/// write. Collapsing them would make `release_lease` *restore* permission instead
/// of revoking it.
#[derive(Debug)]
enum LeaseState {
    Unleased,
    /// Was `Unleased` until another writer opened the table. Final.
    Replaced,
    Held(WriterLease),
    Released,
}

impl Table {
    /// Opens (or creates) this table's WAL and replays it into a fresh
    /// memtable — crash recovery, so a process that died between writes and
    /// its last flush comes back up with exactly the state it acked before
    /// dying. Also heals a leftover rotated WAL from a flush that was
    /// interrupted mid-checkpoint (see `super::wal`'s module doc) before
    /// replaying, so that gets recovered too, not just plain writes.
    ///
    /// `access` is what keeps a second writer off the table, which would silently
    /// corrupt it: a [`WriterLease`], to renew on a timer with
    /// [`Self::renew_lease`], or [`WriterAccess::SingleProcess`] if nothing else
    /// writes it. A lease that isn't renewed makes this handle refuse writes once
    /// it expires. `SingleProcess` fails, before touching the log, while the bucket
    /// holds a live lease or one that can't be read.
    ///
    /// `acknowledge` is what the `Ok` of a write promises: that it is on this machine's
    /// disk, or in the bucket. See [`Acknowledge`] for what each one costs. It isn't
    /// stored, and can be another one the next time.
    ///
    /// Fails if another handle, in this process or another, has the same
    /// [`TableConfig::wal_path`] open; dropping that one is what frees it, once a write to
    /// it that was cancelled, if any, has got to its end. Also
    /// fails, before touching the log, if [`TableConfig::root`] is invalid or
    /// the lease was acquired for another root.
    ///
    /// A new table is [`ErrorKind::Refused`] where the store would
    /// leave its objects out of its listings, as MinIO does below the key of another object: a
    /// part of the root other than the first ends in `.json`. One already stored opens. If all
    /// that a table has is a local log, [`Self::read_log`] returns its rows.
    ///
    /// Also fails if the log is damaged before its end, or has fewer records than
    /// were acknowledged. Only a write that a crash interrupted is dropped.
    /// [`Self::salvage_log`] returns the rows that are left.
    ///
    /// Also fails, giving up none of them, if the log holds rows from before a
    /// flush that isn't its own: another writer has published since, or the log
    /// was restored from a copy. They would replace newer rows, and nothing says
    /// which ones, so what to do with them is the caller's decision:
    /// [`Self::read_log`] returns them, and with the log moved away the table opens
    /// without them. The same goes for a manifest older than the one the log
    /// follows, rows or not: someone put it back, and going on from it would drop
    /// what was flushed since. Telling takes reading the manifest, so opening needs
    /// the bucket to be reachable.
    ///
    /// A write to the manifest shuts out every earlier writer: from then on their
    /// flushes and compactions fail, whatever their clocks say of their leases (see
    /// [`super::lease`]). One to the stored lease records that the table was opened,
    /// and rows logged by an earlier writer are refused too once another one has
    /// opened it. Fails if someone took the lease meanwhile, and if the manifest is so
    /// full that it has no room for this writer's generation, which takes less than a
    /// hundred bytes: [`super::compact`] makes room without opening the table.
    ///
    /// A lease given to an `open` that fails isn't released, so other holders have
    /// to wait until it expires; its own can acquire it again at once.
    ///
    /// Left halfway in a runtime that nobody drives any more, or not polled, it keeps no other `open` of this process
    /// from the log: that one waits for up to a second to see if somebody goes on with it. If somebody does later, this
    /// one fails with [`ErrorKind::Conflict`].
    pub async fn open(config: TableConfig, access: WriterAccess, acknowledge: Acknowledge) -> Result<Self> {
        // First: also when this call fails, the log may hold rows that are nowhere else.
        keep_log_out(&config);
        halfway::run(|holder| Self::open_as(holder, config, access, acknowledge)).await
    }

    async fn open_as(
        holder: Holder,
        config: TableConfig,
        access: WriterAccess,
        acknowledge: Acknowledge,
    ) -> Result<Self> {
        // Here and not at the first flush, which would fail with rows already
        // acknowledged.
        crate::error::check!(
            InvalidInput,
            config.rows_per_block > 0,
            "{}: rows_per_block is 0, so this table could never flush",
            config.root
        );
        crate::error::check!(
            InvalidInput,
            config.max_unflushed_bytes != Some(0),
            "{}: max_unflushed_bytes is 0, so this table could never take a row",
            config.root
        );
        validate_table_root(&config.root)?;
        // It would look guarded while nothing kept a second writer off this root.
        if let WriterAccess::Leased(lease) = &access {
            crate::error::check!(
                InvalidInput,
                lease.root() == config.root,
                "{}: the writer lease given was acquired for another table, {:?}",
                config.root,
                lease.root()
            );
        }
        // Every WAL frame is sealed under this table's own key — see
        // `super::wal`'s module doc for why the log can't sit in the clear.
        let aad = super::wal::wal_aad(&config.root);
        // Not in `acquire`: a log that can't be written to can still be read.
        super::wal::require_sync(&config.wal_path).await?;
        // Before healing, which already replaces the file.
        let lock = WalLock::acquire(&config.wal_path, &holder).await?;
        // Before the table is claimed: an open that claimed it and then refused the
        // log would leave its rows looking older than another writer's, and every
        // later open would refuse them for that.
        super::wal::check_log(&config.wal_path, &config.cipher, &aad, config.accept_lost_records).await?;
        // Not before the lock: a second open of the same log fails, and mustn't
        // replace the handle that has it.
        let (mut lease, leased) = match access {
            WriterAccess::Leased(lease) => (lease, true),
            WriterAccess::SingleProcess => (
                WriterLease::claim(config.backend.as_ref(), &config.cipher, &config.root).await?,
                false,
            ),
        };
        super::wal::heal_rotating_wal(&config.wal_path, &config.cipher, &aad).await?;
        let mut recovered = Wal::recover(
            lock,
            config.wal_path.clone(),
            config.cipher.clone(),
            aad,
            config.accept_lost_records,
        )
        .await?;
        let generation = take_over(&config, &mut recovered, &mut lease).await?;
        // After the log says it: dying in between, the other way round, would
        // leave this writer's own rows looking like someone else's leftovers.
        lease.record_opened(config.backend.as_ref(), &config.cipher).await?;
        let mut memtable = Memtable::default();
        for (key, value) in recovered.rows {
            match value {
                MemValue::Put(bytes) => memtable.put(key, bytes),
                MemValue::Tombstone => memtable.delete(key),
            }
        }
        let limits = Limits::of(&config);
        let log = recovered.wal.size();
        Ok(Table {
            backend: config.backend,
            cipher: config.cipher,
            root: config.root,
            flush_threshold_bytes: config.flush_threshold_bytes,
            limits,
            rows_per_block: config.rows_per_block,
            schema: config.schema,
            log: Arc::new(Mutex::new(Some(recovered.wal))),
            log_turns: Permits::new(1),
            state: Arc::new(Mutex::new(State {
                memtable,
                flushing: None,
                flushing_as: Generation::default(),
                log,
                progress: Progress::default(),
            })),
            read_only: false,
            acknowledge,
            lease: Mutex::new(if leased {
                LeaseState::Held(lease)
            } else {
                LeaseState::Unleased
            }),
            renewal_turns: Permits::new(1),
            flush_turns: Permits::new(1),
            drain_gate: Permits::new(WHOLE),
            flushes: AtomicU64::new(generation.flushes),
            writer: generation.writer,
        })
    }

    /// Reads the rows in the log at [`TableConfig::wal_path`] without opening the
    /// table: how to get back what a writer acknowledged and could no longer
    /// publish, because another one opened the table and [`Self::open`] refuses
    /// the log. Doesn't change the log, and makes no request to the bucket; only
    /// the `<wal_path>.lock` file is created if it isn't there.
    ///
    /// Nothing tells which rows are newer, these or the table's: someone may have
    /// written the same keys since. A flush whose reply got lost may also have
    /// published some of these. So compare each with [`Self::get`] before writing it
    /// again with [`Self::put`] or [`Self::delete`] in the table opened by its
    /// current writer.
    ///
    /// The keys in the log of a [`super::SecondaryLsmIndex`] are its composite ones.
    /// They go back as they are, through [`super::SecondaryLsmIndex::table`].
    ///
    /// Nothing here or in the bucket's maintenance removes a refused log. Once its
    /// rows are flushed elsewhere, delete `wal_path`, and `<wal_path>.rotating` if
    /// there is one: a flush that failed leaves it, with rows that this returns too.
    ///
    /// The log is sealed under the bucket's key, so read it before
    /// [`crate::key_rotation::forget_key`] drops the one it was written with.
    ///
    /// # Errors
    ///
    /// - [`ErrorKind::NotFound`] if there is no log.
    /// - [`ErrorKind::Conflict`] while a handle has it
    ///   open, a replaced one included: drop that one first.
    /// - [`ErrorKind::Corrupt`], returning no row, if it
    ///   is damaged before its end, or is from another [`TableConfig::root`] or key.
    ///   [`Self::salvage_log`] returns the rows around damage.
    ///
    /// A damaged end is not an error: look at [`LogContents::unreadable_bytes`] and
    /// [`LogContents::missing_records`].
    pub async fn read_log(config: &TableConfig) -> Result<LogContents> {
        keep_log_out(config);
        super::wal::read_log(&config.wal_path, &config.cipher, &super::wal::wal_aad(&config.root))
            .await
            .with_context(|| format!("{}: reading the log {}", config.root, config.wal_path.display()))
    }

    /// The rows around the damage in a log that [`Self::open`] and
    /// [`Self::read_log`] refuse, and every gap between them. For a log that nothing
    /// better is left of: use [`Self::read_log`] first.
    ///
    /// What is lost in a gap may be newer than any row returned here: a later value
    /// of the same key, or its delete. So what [`Self::read_log`] says about
    /// comparing with the table before writing a row again goes twice for these.
    ///
    /// Like it, this changes nothing in the log and makes no request to the bucket.
    /// To salvage a log that [`Self::open`] kept as `<wal_path>.damaged-<n>`, give
    /// that as [`TableConfig::wal_path`].
    ///
    /// With encryption disabled nothing vouches for what a record says, only for
    /// where it starts and ends: damage inside one goes unnoticed, as it does in
    /// `read_log`, and bytes of a damaged row that look like a record pass for one.
    ///
    /// # Errors
    ///
    /// Those of [`Self::read_log`], except that a log is only
    /// [`ErrorKind::Corrupt`] if nothing in it can be
    /// read, as with one from another [`TableConfig::root`] or key.
    pub async fn salvage_log(config: &TableConfig) -> Result<SalvagedLog> {
        keep_log_out(config);
        super::wal::salvage_log(&config.wal_path, &config.cipher, &super::wal::wal_aad(&config.root))
            .await
            .with_context(|| format!("{}: salvaging the log {}", config.root, config.wal_path.display()))
    }

    /// Opens the table for reading only: no WAL is created or replayed, the
    /// memtable stays empty, and every write path refuses.
    ///
    /// This is how a process that isn't the writer reads an LSM table. Opening
    /// it with [`Self::open`] instead would create a WAL, accept writes, and
    /// eventually flush them — becoming exactly the second writer that
    /// [`super::lease`] exists to prevent, only without having asked anyone.
    ///
    /// A reader sees everything flushed and nothing that isn't, so how stale it
    /// can be is decided entirely by how often the writer flushes — see
    /// [`super::LsmMaintenanceConfig::flush_even_if_small`].
    pub async fn open_read_only(config: TableConfig) -> Result<Self> {
        let limits = Limits::of(&config);
        Ok(Table {
            backend: config.backend,
            cipher: config.cipher,
            root: config.root,
            flush_threshold_bytes: config.flush_threshold_bytes,
            limits,
            rows_per_block: config.rows_per_block,
            schema: config.schema,
            log: Arc::default(),
            log_turns: Permits::new(1),
            state: Arc::new(Mutex::new(State {
                memtable: Memtable::default(),
                flushing: None,
                flushing_as: Generation::default(),
                log: LogSize::default(),
                progress: Progress::default(),
            })),
            read_only: true,
            // Of no write: there are none.
            acknowledge: Acknowledge::InLocalLog,
            lease: Mutex::new(LeaseState::Unleased),
            renewal_turns: Permits::new(1),
            flush_turns: Permits::new(1),
            drain_gate: Permits::new(WHOLE),
            flushes: AtomicU64::new(0),
            writer: 0,
        })
    }

    /// `true` if this handle refuses writes.
    pub fn is_read_only(&self) -> bool {
        self.read_only
    }

    /// Errors unless this handle may write: it isn't read-only, and its lease
    /// (if it has one) still looks valid by the local clock.
    ///
    /// The lease check is deliberately local — asking the bucket whether the
    /// lease still holds, on every write, would cost exactly the round trip
    /// that acking into a local WAL exists to avoid. So it proves nothing about
    /// other writers: what does is the manifest that a flush replaces (see
    /// [`super::manifest`]).
    fn ensure_writable(&self) -> Result<()> {
        if self.read_only {
            crate::error::fail!(InvalidInput, "{}: this table was opened read-only", self.root);
        }
        match &*lock(&self.lease) {
            LeaseState::Unleased => Ok(()),
            LeaseState::Replaced => self.refuse_replaced(),
            LeaseState::Held(lease) if lease.looks_valid() => Ok(()),
            LeaseState::Held(lease) if lease.is_lost() => crate::error::fail!(
                Conflict,
                "{}: the writer lease of {:?} was lost to another holder -- this handle may no longer write",
                self.root,
                lease.holder_id()
            ),
            LeaseState::Held(lease) => crate::error::fail!(
                Conflict,
                "{}: writer lease held by {:?} has expired locally -- renew it before writing again",
                self.root,
                lease.holder_id()
            ),
            LeaseState::Released => crate::error::fail!(
                InvalidInput,
                "{}: this handle released its writer lease and may no longer write",
                self.root
            ),
        }
    }

    /// Extends this table's writer lease, if it has one. With
    /// [`WriterAccess::SingleProcess`] there is nothing to extend, and this only
    /// asks the bucket whether another writer has opened the table, as every flush
    /// does. No-op on a read-only table. So a caller's timer doesn't have to know
    /// whether a lease is in play.
    ///
    /// Errors if there is another writer: it now believes it owns this table, so
    /// this handle refuses to write from then on.
    pub async fn renew_lease(&self) -> Result<()> {
        if self.read_only {
            return Ok(());
        }
        self.ensure_not_replaced().await?;
        let pulse = Pulse::new();
        pulse.follow(self.renew_held(&pulse)).await
    }

    async fn renew_held(&self, pulse: &Arc<Pulse>) -> Result<()> {
        let _turn = self.renewal_turns.acquire(pulse).await;
        let mut renewed = match &*lock(&self.lease) {
            LeaseState::Held(lease) => lease.to_renew(),
            other => return self.unrenewable(other),
        };
        let done = renewed.renew(self.backend.as_ref(), &self.cipher).await;
        if let LeaseState::Held(lease) = &mut *lock(&self.lease) {
            lease.take_from(renewed);
        }
        done
    }

    /// The answer to renewing a lease that isn't held.
    fn unrenewable(&self, state: &LeaseState) -> Result<()> {
        match state {
            LeaseState::Held(_) | LeaseState::Unleased | LeaseState::Replaced => Ok(()),
            LeaseState::Released => {
                crate::error::fail!(
                    InvalidInput,
                    "{}: this handle released its writer lease, there is nothing to renew",
                    self.root
                )
            }
        }
    }

    /// Fails if this handle has no lease and another writer opened the table after
    /// it. One with a lease learns that from renewing it.
    async fn ensure_not_replaced(&self) -> Result<()> {
        match &*lock(&self.lease) {
            LeaseState::Unleased => {}
            LeaseState::Replaced => return self.refuse_replaced(),
            LeaseState::Held(_) | LeaseState::Released => return Ok(()),
        }
        // Without the lock, or a slow bucket would hold up every put.
        let last_opened = stored_last_opened(self.backend.as_ref(), &self.cipher, &self.root).await?;
        // Not only a later one: if the lease was deleted, there may be none, or that
        // of a host whose clock is behind.
        if last_opened == self.writer {
            return Ok(());
        }
        self.stop_writing();
        self.refuse_replaced()
    }

    fn refuse_replaced(&self) -> Result<()> {
        crate::error::fail!(
            Conflict,
            "{}: another writer has opened this table since -- this handle may no longer write",
            self.root
        )
    }

    /// For when the bucket shows that a later writer has the table.
    fn stop_writing(&self) {
        let mut state = lock(&self.lease);
        match &mut *state {
            LeaseState::Held(lease) => lease.lose(),
            LeaseState::Unleased => *state = LeaseState::Replaced,
            LeaseState::Replaced | LeaseState::Released => {}
        }
    }

    /// Gives up this table's writer lease so the next writer doesn't have to
    /// wait out its TTL. Writes are refused afterwards — the handle keeps its
    /// data, it just no longer holds the right to publish it. Flush first: once
    /// another holder opens the table, only [`Self::read_log`] gets at the rows
    /// still in this one's log.
    ///
    /// Waits for a flush under way: one that landed after the next writer opened
    /// the table would put older rows on top of its own.
    pub async fn release_lease(&self) {
        let pulse = Pulse::new();
        let release = async {
            let _flush = self.flush_turns.acquire(&pulse).await;
            let _renewal = self.renewal_turns.acquire(&pulse).await;
            let released = std::mem::replace(&mut *lock(&self.lease), LeaseState::Released);
            if let LeaseState::Held(lease) = released {
                lease.release(self.backend.as_ref(), &self.cipher).await;
            }
        };
        pulse.follow(release).await;
    }

    /// Who currently holds this table's writer lease, per the bucket. `None`
    /// if nobody does.
    pub async fn lease_holder(&self) -> Result<Option<String>> {
        Ok(WriterLease::current(self.backend.as_ref(), &self.cipher, &self.root)
            .await?
            .map(|record| record.holder_id))
    }

    /// Returns once the row is where the table was opened to acknowledge it.
    ///
    /// With [`Acknowledge::InLocalLog`], that is the local log, with no request to the
    /// bucket. Until a flush, the row exists only there: losing the disk loses it, and a
    /// table opened with another `wal_path`, on another host say, doesn't have it.
    ///
    /// With [`Acknowledge::InBucket`], the row is published: the manifest in the bucket
    /// lists it. [`Self::get`] and the scans of this handle find it from the moment it is
    /// in the log, before that and also if publishing it fails.
    ///
    /// On a table with a declared [`TableConfig::schema`], `value` has to be
    /// an encoded row that matches it; [`Self::put_typed`] does the encoding.
    ///
    /// # Errors
    ///
    /// [`ErrorKind::Overloaded`], with nothing logged, if the rows that aren't flushed take
    /// [`TableConfig::max_unflushed_bytes`], or the log four times that, and flushing them fails.
    ///
    /// Besides a failed append, also when `key` is longer than 4 KiB, whether or not
    /// it is already stored: an older version took those, and they can still be
    /// read and deleted.
    ///
    /// With [`Acknowledge::InBucket`], also whenever the row couldn't be published. An
    /// [`ErrorKind::Unconfirmed`] means that it may still
    /// be later, and any other kind that it won't.
    pub async fn put(&self, key: LsmKey, value: Vec<u8>) -> Result<()> {
        self.ensure_key_fits(&key)?;
        if let Some(schema) = &self.schema {
            typed_block::decode_row(schema, &key, &value, ErrorKind::InvalidInput)?;
        }
        self.write(key, MemValue::Put(value)).await
    }

    fn ensure_key_fits(&self, key: &[u8]) -> Result<()> {
        crate::error::check!(
            InvalidInput,
            key.len() <= MAX_KEY_BYTES,
            "{}: the key is {} bytes long, over the {MAX_KEY_BYTES}-byte limit",
            self.root,
            key.len()
        );
        Ok(())
    }

    /// Deletes `key`, which needn't be stored. Returns when [`Self::put`] would, and its
    /// errors mean the same.
    pub async fn delete(&self, key: LsmKey) -> Result<()> {
        self.write(key, MemValue::Tombstone).await
    }

    /// [`Self::put`] and [`Self::delete`], once the row is known to be something a flush
    /// can encode.
    async fn write(&self, key: LsmKey, value: MemValue) -> Result<()> {
        self.ensure_writable()?;
        let pulse = Pulse::new();
        let write = async {
            let ticket = self.log_once_there_is_room(&pulse, key, value).await?;
            match self.acknowledge {
                Acknowledge::InLocalLog => Ok(()),
                Acknowledge::InBucket => self.wait_published(&pulse, ticket).await,
            }
        };
        pulse.follow(write).await
    }

    /// Logs the write, after a flush if there is no room for its row.
    async fn log_once_there_is_room(&self, pulse: &Arc<Pulse>, mut key: LsmKey, mut value: MemValue) -> Result<Ticket> {
        loop {
            let failures = match self.log_write(pulse, key, value).await? {
                Logged::Done(ticket) => return Ok(ticket),
                Logged::NoRoom(refused_key, refused_value, failures) => {
                    (key, value) = (refused_key, refused_value);
                    failures
                }
            };
            self.make_room(pulse, failures).await?;
        }
    }

    /// Flushes, unless somebody has meanwhile. Of all the writes that wait here the first does
    /// it, and if it fails the others fail with it, instead of each trying again after all the
    /// ones before it. `failures` is from when this one found no room.
    async fn make_room(&self, pulse: &Arc<Pulse>, failures: u64) -> Result<()> {
        let _turn = self.flush_turns.acquire(pulse).await;
        {
            let state = lock(&self.state);
            if !state.is_full(self.limits) {
                return Ok(());
            }
            if let Some(cause) = state.progress.failure_since(failures) {
                return Err(self.no_room(&state, cause));
            }
        }
        match self.flush_alone(pulse).await {
            Ok(_) => Ok(()),
            Err(cause) => {
                // If this handle may no longer write, there won't be room later either.
                self.ensure_writable()?;
                // It put together what an earlier one had left and what replaced some of it.
                let state = lock(&self.state);
                if !state.is_full(self.limits) {
                    return Ok(());
                }
                Err(self.no_room(&state, cause))
            }
        }
    }

    fn no_room(&self, state: &State, cause: anyhow::Error) -> anyhow::Error {
        let max = self.limits.held_bytes;
        let what = if state.is_log_full(self.limits) {
            format!(
                "the local log takes {} bytes, and it may take {MAX_LOG_LIMITS} times the {max} that rows may take",
                state.log.current.saturating_add(state.log.rotated)
            )
        } else {
            format!("the rows that aren't flushed take {max} bytes, the most that are held")
        };
        ErrorKind::Overloaded.context(
            cause,
            format!(
                "{}: the write was not taken: {what} (TableConfig::max_unflushed_bytes), and flushing them failed",
                self.root
            ),
        )
    }

    async fn log_write(&self, pulse: &Arc<Pulse>, key: LsmKey, value: MemValue) -> Result<Logged> {
        let _turn = self.log_turns.acquire(pulse).await;
        let state = Arc::clone(&self.state);
        let limits = self.limits;
        let logged = self.with_log(move |wal| {
            {
                // With the log locked, as whatever adds rows has it: nobody else takes the room.
                let state = lock(&state);
                if !state.has_room(&key, &value, limits) {
                    return Ok(Logged::NoRoom(key, value, state.progress.failures()));
                }
            }
            match &value {
                MemValue::Put(bytes) => here(wal.append_put(&key, bytes))?,
                MemValue::Tombstone => here(wal.append_delete(&key))?,
            }
            let mut state = lock(&state);
            match value {
                MemValue::Put(bytes) => state.memtable.put(key, bytes),
                MemValue::Tombstone => state.memtable.delete(key),
            }
            Ok(Logged::Done(state.progress.ticket()))
        });
        logged.await.map_err(|error| self.unlogged(error))
    }

    /// Runs `work` on the log, as one job that nobody else gets in between of. Not if this future is dropped before it
    /// begins, and to its end if it is later.
    async fn with_log<T: Send + 'static>(
        &self,
        work: impl FnOnce(&mut Wal) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let given_up = GivenUp::default();
        let _caller = given_up.unless_kept();
        let (log, state) = (Arc::clone(&self.log), Arc::clone(&self.state));
        blocking::run(move || {
            let mut log = lock(&log);
            given_up.refuse()?;
            let wal = log.as_mut().context("a table open to read has no log")?;
            let done = work(wal);
            // Also if it failed: a rotation may have got some of the way.
            lock(&state).log = wal.size();
            done
        })
        .await
        .context("a job on the log didn't get to its end")?
    }

    /// The error of a write that didn't get into the log, for all this process knows: a
    /// failed append can leave a whole record behind, which the next one cuts off and a
    /// crash before that brings back.
    fn unlogged(&self, error: anyhow::Error) -> anyhow::Error {
        if self.acknowledge == Acknowledge::InLocalLog || ErrorKind::of(&error) == ErrorKind::InvalidInput {
            return error;
        }
        ErrorKind::Unconfirmed.context(
            error,
            format!(
                "{}: the write failed in the local log; if the process dies before another write, it may still be \
                 published when the table is next opened",
                self.root
            ),
        )
    }

    /// Returns once the manifest lists the write that got `ticket`, or a newer one of the
    /// same key.
    ///
    /// Whoever gets the lock first flushes for all the writes logged by then, and the
    /// others find theirs published. Nobody is appointed to do it, so that a call dropped
    /// halfway leaves nobody waiting for it.
    async fn wait_published(&self, pulse: &Arc<Pulse>, ticket: Ticket) -> Result<()> {
        let _turn = self.flush_turns.acquire(pulse).await;
        {
            let state = lock(&self.state);
            if state.progress.is_published(ticket) {
                return Ok(());
            }
            if let Some(cause) = state.progress.failure_of(ticket) {
                return Err(state.progress.unpublished(&self.root, ticket, cause));
            }
        }
        match self.flush_alone(pulse).await {
            Ok(_) => Ok(()),
            Err(cause) => {
                let state = lock(&self.state);
                // By another flush, that this one was passed over for.
                if state.progress.is_published(ticket) {
                    return Ok(());
                }
                Err(state.progress.unpublished(&self.root, ticket, cause))
            }
        }
    }

    /// Reads back a key's state among the *unflushed* rows only (the memtable,
    /// then whatever a flush hasn't published yet) — never touches the
    /// manifest or the bucket. Named deliberately not `get`: [`Self::get`] is
    /// the complete read (these, then every flushed SSTable); this one exists for read-your-own-write within one
    /// flush window without paying for a manifest fetch, and for this
    /// module's own tests.
    pub async fn get_unflushed(&self, key: &[u8]) -> Option<MemValue> {
        lock(&self.state).get(key).cloned()
    }

    /// [`Self::put`] for a table with a declared [`TableConfig::schema`] --
    /// `row` must match it exactly (`Schema::validate`), checked here so
    /// a mismatch fails immediately with a clear error instead of only
    /// surfacing later at [`Self::flush`] time when the whole block it
    /// landed in fails to columnarize. So does an `Array` or `Json` value
    /// nested too deep to be read back (around a thousand levels). `key` has the
    /// same limit as in [`Self::put`].
    pub async fn put_typed(&self, key: LsmKey, row: Vec<Value>) -> Result<()> {
        let schema = self.schema.as_ref().ok_or_else(|| {
            ErrorKind::InvalidInput.tag(anyhow::anyhow!(
                "put_typed needs a schema (see TableConfig::with_schema)"
            ))
        })?;
        self.ensure_key_fits(&key)?;
        let bytes = typed_block::encode_row(schema, &key, &row)?;
        self.write(key, MemValue::Put(bytes)).await
    }

    /// [`Self::get`] for a table with a declared [`TableConfig::schema`].
    ///
    /// # Errors
    ///
    /// Also when the stored row doesn't match the schema: one written with
    /// another, or by a version whose [`Self::put`] didn't check. Deleting `key`
    /// clears one that is still unflushed.
    pub async fn get_typed(&self, key: &[u8]) -> Result<Option<Vec<Value>>> {
        let schema = self.schema.as_ref().ok_or_else(|| {
            ErrorKind::InvalidInput.tag(anyhow::anyhow!(
                "get_typed needs a schema (see TableConfig::with_schema)"
            ))
        })?;
        let bytes = self.get(key).await?;
        bytes
            .map(|bytes| typed_block::decode_row(schema, key, &bytes, ErrorKind::Corrupt))
            .transpose()
    }

    /// The complete read: the unflushed rows first (always the freshest
    /// state, see [`Self::get_unflushed`]), then the manifest's SSTables from most to least recently flushed, stopping at
    /// the first one that has an answer -- a `Put` (returns the value) or a
    /// `Tombstone` (the key was deleted since whichever older SSTable, if
    /// any, still has a stale value for it; `None` is the correct answer,
    /// not "keep looking"). `None` if nothing anywhere ever had this key.
    ///
    /// Re-fetches the manifest on every call rather than caching it --
    /// other processes can be flushing the same table's data (this is a
    /// read, not the single-writer path), and a manifest object is small
    /// enough that this is nowhere near the cost `get_range`-driven block
    /// fetches are optimizing away.
    pub async fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        if let Some(value) = self.get_unflushed(key).await {
            return Ok(mem_value_to_get_result(value));
        }
        // One retry on any error: a concurrent `compact()` can swap the
        // manifest over to a merged SSTable and delete the old ones right
        // after this call loaded the *old* manifest but before it finished
        // reading one of them, turning a perfectly normal compaction into a
        // spurious "missing object" failure here. Reloading the manifest
        // (which `get_from_sstables` does fresh each call) and trying again
        // once resolves that -- a real, persistent failure still surfaces
        // from the second attempt. A cache would answer that reload with the
        // same old manifest, hence the eviction.
        match self.get_from_sstables(key).await {
            Ok(result) => Ok(result),
            Err(_) => {
                manifest::evict(self.backend.as_ref(), &self.root);
                self.get_from_sstables(key).await
            }
        }
    }

    /// Every read of the manifest but the first goes through here, so that a
    /// writer never answers from, or builds on, one older than its own last. A
    /// read-only table has no such knowledge and takes what it finds.
    async fn load_manifest(&self) -> Result<(Manifest, Option<String>)> {
        // Before the request: a flush that ends during it makes the answer look
        // old when it isn't.
        let flushes = self.flushes.load(Ordering::Relaxed);
        manifest::load_since(self.backend.as_ref(), &self.cipher, &self.root, flushes).await
    }

    async fn get_from_sstables(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let (manifest, _) = self.load_manifest().await?;
        for entry in manifest.sstables.iter().rev() {
            if key < entry.min_key.as_slice() || key > entry.max_key.as_slice() {
                continue; // key can't possibly be in this SSTable's range
            }
            if let Some(value) =
                lookup_in_sstable(self.backend.as_ref(), &self.cipher, self.schema.as_ref(), entry, key).await?
            {
                return Ok(mem_value_to_get_result(value));
            }
        }
        Ok(None)
    }

    /// Every live row with `start <= key < end` (either bound `None` for
    /// unbounded), merged from the memtable and every overlapping SSTable —
    /// `docs/s3db-fulldb-roadmap.md` phase 5's range scan: SSTables outside
    /// `[start, end)` entirely are skipped via their manifest-recorded
    /// `min_key`/`max_key` without a single request, and *within* an
    /// overlapping SSTable only the blocks that could contain a matching
    /// key are fetched (via `get_range`, per block's own `min_key`/`max_key`
    /// in its `block_index` entry) -- never the whole object, same
    /// discipline [`Self::get`]'s point lookup already applies.
    ///
    /// Merge order is oldest SSTable to newest, then the memtable last (so
    /// it always wins) -- the same rule [`crate::lsm::compactor`] uses,
    /// just scoped to a key range and read-only.
    ///
    /// The rows are those of one point in time, whatever is written or flushed
    /// meanwhile: a write is only there with all those acknowledged before it. In a
    /// process that isn't the writer, it is that of the last flush.
    ///
    /// Fails with an [`ErrorKind::Conflict`] if another
    /// writer has opened the table and this handle still has rows in the range that it
    /// couldn't flush: the table never had both.
    pub async fn scan(&self, start: Option<&[u8]>, end: Option<&[u8]>) -> Result<Vec<(LsmKey, Vec<u8>)>> {
        self.scan_ranges(&[(start, end)]).await
    }

    /// [`Self::scan`] over several ranges at one point in time: a row that a writer
    /// moves from one to another between two scans could be missing from both.
    pub(super) async fn scan_ranges(&self, ranges: &[KeyRange<'_>]) -> Result<Vec<(LsmKey, Vec<u8>)>> {
        let merged = self.scan_merged(ranges, &[]).await?;
        Ok(merged
            .into_iter()
            .filter_map(|(key, value)| mem_value_to_get_result(value).map(|bytes| (key, bytes)))
            .collect())
    }

    /// [`Self::scan`] for a table with a declared [`TableConfig::schema`],
    /// decoding each row the same way [`Self::get_typed`] does: one that doesn't
    /// match the schema fails the whole scan.
    pub async fn scan_typed(&self, start: Option<&[u8]>, end: Option<&[u8]>) -> Result<Vec<(LsmKey, Vec<Value>)>> {
        let schema = self.schema.as_ref().ok_or_else(|| {
            ErrorKind::InvalidInput.tag(anyhow::anyhow!(
                "scan_typed needs a schema (see TableConfig::with_schema)"
            ))
        })?;
        self.scan(start, end)
            .await?
            .into_iter()
            .map(|(key, bytes)| typed_block::decode_row(schema, &key, &bytes, ErrorKind::Corrupt).map(|row| (key, row)))
            .collect()
    }

    /// [`Self::scan_typed`] plus `predicates` (phase 8's query builder,
    /// [`crate::lsm::query::Predicate`]) -- every returned row satisfies
    /// every predicate, exactly as if they'd been applied as a plain
    /// in-memory filter afterward. The difference is I/O, not correctness:
    /// a block whose [`super::ColumnStats`] prove no row in it could
    /// possibly match (`query::Predicate::cannot_match`) is skipped before ever
    /// being fetched, on top of the key-range skip [`Self::scan`] already
    /// does -- unless its keys overlap rows already read from an older
    /// SSTable, which it may replace or delete. A predicate that can't be
    /// decided from stats alone still gets the real per-row check below --
    /// pruning only ever removes work, it never changes the answer.
    pub async fn scan_typed_where(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        predicates: &[query::Predicate],
    ) -> Result<Vec<(LsmKey, Vec<Value>)>> {
        let schema = self.schema.as_ref().ok_or_else(|| {
            ErrorKind::InvalidInput.tag(anyhow::anyhow!(
                "scan_typed_where needs a schema (see TableConfig::with_schema)"
            ))
        })?;
        let merged = self.scan_merged(&[(start, end)], predicates).await?;
        let mut out = Vec::new();
        for (key, value) in merged {
            let Some(bytes) = mem_value_to_get_result(value) else {
                continue;
            };
            // Before the predicates: none can say anything about a value of a
            // kind its column doesn't have, and "no match" would hide the row.
            let row = typed_block::decode_row(schema, &key, &bytes, ErrorKind::Corrupt)?;
            if predicates.iter().all(|p| p.matches(&row)) {
                out.push((key, row));
            }
        }
        Ok(out)
    }

    /// The shared merge behind [`Self::scan`]/[`Self::scan_typed_where`]:
    /// every SSTable whose `[min_key, max_key]` overlaps one of `ranges`,
    /// oldest to newest, then the memtable last (always freshest) -- same
    /// order [`crate::lsm::compactor`] merges in. `predicates` (empty for
    /// [`Self::scan`]) only ever affects which *blocks* get fetched inside
    /// an overlapping SSTable, never which keys land in the result --
    /// that final filter is each caller's own job.
    async fn scan_merged(
        &self,
        ranges: &[KeyRange<'_>],
        predicates: &[query::Predicate],
    ) -> Result<BTreeMap<LsmKey, MemValue>> {
        // Same one-retry reasoning as `Self::get`: a concurrent `compact()` can
        // delete an SSTable this scan just started reading, right after this
        // call's own manifest load. All of it over again, because the manifest
        // reloaded may have rows newer than the unflushed ones of the first time.
        match self.scan_once(ranges, predicates).await {
            Ok(merged) => Ok(merged),
            Err(_) => {
                manifest::evict(self.backend.as_ref(), &self.root);
                self.scan_once(ranges, predicates).await
            }
        }
    }

    async fn scan_once(
        &self,
        ranges: &[KeyRange<'_>],
        predicates: &[query::Predicate],
    ) -> Result<BTreeMap<LsmKey, MemValue>> {
        let pulse = Pulse::new();
        let Snapshot { manifest, unflushed } = pulse.follow(self.snapshot(&pulse, ranges)).await?;
        let mut merged = self.scan_sstables_merged(&manifest, ranges, predicates).await?;
        // Applied last so it overrides whatever any older SSTable had for the
        // same key, tombstones included.
        merged.extend(unflushed);
        Ok(merged)
    }

    /// The unflushed rows in `ranges`, and the manifest from the same moment.
    ///
    /// Reading the manifest takes a request, and rows written during it can be in the
    /// manifest it returns if a flush took them that quickly. Next to the unflushed rows
    /// from before it, they would be there without the writes that came before them, or
    /// under a value they replaced. The other way round, with the manifest first, a flush
    /// could take rows out of both. So it only counts if no flush began in between.
    async fn snapshot(&self, pulse: &Arc<Pulse>, ranges: &[KeyRange<'_>]) -> Result<Snapshot> {
        let mut attempts = 0;
        loop {
            // Not from the start: a bucket that is slow to answer a scan would hold up every
            // flush.
            let _no_drain = match attempts < FREE_SNAPSHOT_ATTEMPTS {
                true => None,
                false => Some(self.drain_gate.acquire(pulse).await),
            };
            attempts += 1;
            let (unflushed, drains) = self.unflushed(ranges);
            let (manifest, _) = self.load_manifest().await?;
            // With the gate too: a flush doesn't wait for a scan that nobody goes on with.
            if lock(&self.state).progress.drains == drains {
                return self.snapshot_of(manifest, unflushed);
            }
        }
    }

    fn unflushed(&self, ranges: &[KeyRange<'_>]) -> (Vec<(LsmKey, MemValue)>, u64) {
        let state = lock(&self.state);
        let rows = ranges.iter().flat_map(|&(start, end)| state.range(start, end));
        (rows.collect(), state.progress.drains)
    }

    fn snapshot_of(&self, manifest: Manifest, unflushed: Vec<(LsmKey, MemValue)>) -> Result<Snapshot> {
        // Those of a replaced writer never get into the table, and may be older than what
        // the later one put in it.
        if !unflushed.is_empty()
            && let Err(replaced) = manifest::ensure_not_replaced(&self.root, &manifest, self.writer)
        {
            self.stop_writing();
            return Err(replaced);
        }
        Ok(Snapshot { manifest, unflushed })
    }

    async fn scan_sstables_merged(
        &self,
        manifest: &Manifest,
        ranges: &[KeyRange<'_>],
        predicates: &[query::Predicate],
    ) -> Result<BTreeMap<LsmKey, MemValue>> {
        let mut merged: BTreeMap<LsmKey, MemValue> = BTreeMap::new();

        for entry in &manifest.sstables {
            for &(start, end) in ranges {
                if let Some(end) = end
                    && entry.min_key.as_slice() >= end
                {
                    continue; // this whole SSTable starts at or after the range
                }
                if let Some(start) = start
                    && entry.max_key.as_slice() < start
                {
                    continue; // this whole SSTable ends before the range
                }
                let rows = scan_sstable(
                    self.backend.as_ref(),
                    &self.cipher,
                    self.schema.as_ref(),
                    entry,
                    (start, end),
                    predicates,
                    &merged,
                )
                .await?;
                merged.extend(rows);
            }
        }

        Ok(merged)
    }

    /// Rows an earlier flush took and never published. `None` while a flush
    /// is running: the ones in `State::flushing` are being dealt with then.
    fn left_unpublished<'a>(&self, state: &'a State) -> Option<&'a Memtable> {
        self.flush_turns.try_acquire(&Pulse::new())?;
        state.flushing.as_deref()
    }

    /// `true` when there is nothing to flush. Distinct from
    /// [`Self::should_flush`], which asks whether a flush is *due*: a table
    /// can hold acked writes that haven't reached the threshold, and a caller
    /// that wants those published anyway (see
    /// [`super::maintenance::LsmMaintenanceConfig::flush_even_if_small`])
    /// needs to tell "nothing to do" apart from "not yet worth it".
    pub async fn is_empty(&self) -> bool {
        let state = lock(&self.state);
        state.memtable.is_empty() && self.left_unpublished(&state).is_none()
    }

    /// `true` once the unflushed rows reach [`TableConfig::flush_threshold_bytes`], or
    /// they or the log [`TableConfig::max_unflushed_bytes`] if that is sooner. With
    /// [`Acknowledge::InBucket`], as soon as there is any: all there can be is what a
    /// failed write or an earlier process left, or writes under way that share the flush.
    pub async fn should_flush(&self) -> bool {
        if self.acknowledge == Acknowledge::InBucket {
            return !self.is_empty().await;
        }
        let state = lock(&self.state);
        let left_unpublished = self.left_unpublished(&state);
        let bytes = state.memtable.approx_bytes() + left_unpublished.map_or(0, Memtable::approx_bytes);
        let held = state.memtable.held_bytes() + left_unpublished.map_or(0, Memtable::held_bytes);
        let has_rows = !state.memtable.is_empty() || left_unpublished.is_some();
        let log = state.log.current + left_unpublished.map_or(0, |_| state.log.rotated);
        bytes >= self.flush_threshold_bytes
            || held >= self.limits.held_bytes
            || (has_rows && log >= self.limits.held_bytes as u64)
    }

    /// Serializes the entire current memtable into one SSTable object,
    /// writes it in a single `put_cas`, and records it in the manifest —
    /// "one flush = one PUT," the move that decouples request volume from
    /// row count (see the module doc). `Ok(None)` if there was nothing to
    /// flush.
    ///
    /// A second concurrent `flush()` waits rather than racing this one's WAL
    /// rotation (see `flush_turns`). Within that, the drain and the WAL rotation happen
    /// under the log's lock, but the SSTable build and the two network calls
    /// (`put_cas`, then the manifest's) run *after* releasing it:
    /// rotation (see `super::wal`'s module doc) hands the WAL's current
    /// file off to a `.rotating` sibling and puts a fresh, empty one in its
    /// place before the lock is released, so [`Self::put`]/[`Self::delete`]
    /// calls landing during this flush's I/O go to that fresh WAL and the
    /// now-empty memtable, never blocking on (or racing) this flush's own
    /// network round trips. Reads keep finding the drained rows in
    /// `State::flushing` until the manifest lists them.
    ///
    /// Ordered `put_cas` -> manifest append -> rotated-file cleanup
    /// specifically so each failure mode is at worst wasteful, never
    /// silently lossy across a restart:
    /// - If the object write succeeds but the manifest append fails, the
    ///   object sits in the bucket unreferenced by anything (a later
    ///   compaction reclaims it) -- but the rows and the rotated file
    ///   are still there, so a crash or retry recovers and flushes them
    ///   again properly.
    /// - If the manifest append succeeds but deleting the rotated file
    ///   afterward fails, the next rotation or `Table::open` folds it
    ///   back into the live WAL -- replaying it again just
    ///   flushes the same rows into a second, redundant SSTable -- wasteful,
    ///   not incorrect: [`Self::get`] already prefers the newest manifest
    ///   entry for any key, and overlapping SSTables are a normal LSM state
    ///   regardless of how they arose.
    ///
    /// Rows leave `State::flushing`, and their records the rotated file, only
    /// once the manifest lists them. That needs no cleanup on failure, which
    /// matters because dropping this future (a timeout, a shutdown) gives no
    /// chance to run any: failed or cancelled, the rows stay readable, stay
    /// replayable, and go out with the next flush.
    ///
    /// Fails without uploading anything when the manifest, one object of at most
    /// 256 KiB, has no room for one more SSTable: [`Self::compact`], then flush
    /// again. It holds over a thousand with short keys, about fifteen with the
    /// longest ones.
    ///
    /// With [`Acknowledge::InBucket`] every write does this by itself.
    pub async fn flush(&self) -> Result<Option<FlushedSSTable>> {
        self.ensure_writable()?;
        let pulse = Pulse::new();
        let flush = async {
            let _turn = self.flush_turns.acquire(&pulse).await;
            self.flush_alone(&pulse).await
        };
        pulse.follow(flush).await
    }

    /// [`Self::flush`] for whoever has the turn for it, leaving a failure for the writes
    /// that were waiting for it.
    async fn flush_alone(&self, pulse: &Arc<Pulse>) -> Result<Option<FlushedSSTable>> {
        let attempt = lock(&self.state).progress.begin();
        let flushed = self.drain_and_publish(pulse).await;
        if let Err(error) = &flushed {
            lock(&self.state).progress.fail(attempt, error);
        }
        flushed
    }

    async fn drain_and_publish(&self, pulse: &Arc<Pulse>) -> Result<Option<FlushedSSTable>> {
        self.ensure_writable()?;
        let generation = Generation::next(self.flushes.load(Ordering::Relaxed), self.writer)?;
        let Some(drained) = self.drain(pulse, generation).await? else {
            return Ok(None);
        };
        let (entry, row_count) = self.publish(&drained).await?;
        self.clean_up(drained).await?;

        Ok(Some(FlushedSSTable {
            key: entry.key,
            min_key: entry.min_key,
            max_key: entry.max_key,
            row_count,
            byte_len: entry.byte_len,
            footer_len: entry.footer_len,
        }))
    }

    /// Takes the rows out of the memtable, and what they are in out of the log. `None` if there are none.
    async fn drain(&self, pulse: &Arc<Pulse>, generation: Generation) -> Result<Option<Drained>> {
        let _drain = self.drain_gate.acquire_many(pulse, WHOLE).await;
        let _turn = self.log_turns.acquire(pulse).await;
        let state = Arc::clone(&self.state);
        self.with_log(move |wal| {
            {
                let mut state = lock(&state);
                if !state.has_rows() {
                    return Ok(None);
                }
                // The log is already as this would leave it: the rows set aside, and the flush that
                // is to publish them named after them. Doing it again would copy all of the log and
                // make it longer, each time that a write finds no room and the bucket doesn't answer.
                if state.memtable.is_empty()
                    && let Some(rows) = state.flushing.clone()
                {
                    state.progress.drains += 1;
                    return Ok(Some(Drained {
                        rows,
                        generation: state.flushing_as,
                        number: state.progress.drains,
                    }));
                }
            }
            // Before touching the rows: if this fails they are still where they were.
            here(wal.rotate())?;
            // Before publishing: a process that dies right after that has to
            // recognise the manifest it finds as its own doing.
            here(wal.append_mark(&generation))?;
            let mut state = lock(&state);
            // The rotated file now also holds an unpublished earlier flush's
            // records, so this one has to publish those rows too.
            state.restore_flushing();
            let rows = Arc::new(std::mem::take(&mut state.memtable));
            state.flushing = Some(Arc::clone(&rows));
            state.flushing_as = generation;
            state.progress.drains += 1;
            Ok(Some(Drained {
                rows,
                generation,
                number: state.progress.drains,
            }))
        })
        .await
    }

    /// Fails if a flush after the one of `drain` has taken its rows along. That one goes on if this was left halfway, and may
    /// have published them with newer ones, which these would replace.
    ///
    /// To be asked with the manifest loaded that is about to be replaced. If the other one begins right after, that manifest
    /// is still the one there or this can't replace it, and the rows of the other one go on top.
    fn ensure_latest_drain(&self, drain: u64) -> Result<()> {
        crate::error::check!(
            Unconfirmed,
            lock(&self.state).progress.drains == drain,
            "{}: this flush was held up, and another one has taken over its rows since. Flush again to know that they are \
             published",
            self.root
        );
        Ok(())
    }

    /// Lets go of rows that the manifest lists. They are durable: the rotated file's records
    /// are now redundant with the new manifest entry.
    async fn clean_up(&self, drained: Drained) -> Result<()> {
        let state = Arc::clone(&self.state);
        self.with_log(move |wal| {
            let mut state = lock(&state);
            state.progress.publish(drained.number);
            // Otherwise what is there is of a later flush, which has these rows too.
            if state.progress.drains == drained.number {
                state.flushing = None;
                wal.remove_rotated();
            }
            Ok(())
        })
        .await
    }

    /// Uploads the rows of `drained` as one SSTable and lists it in the manifest, returning
    /// its entry and how many rows it holds.
    ///
    /// Starts over with a new object whenever the manifest changed since it
    /// was loaded, instead of listing the one already uploaded: whoever changed
    /// it may have deleted that one as an orphan (see [`super::manifest`]). Only
    /// a compaction running during the flush does this, so the extra upload is
    /// rare.
    async fn publish(&self, drained: &Drained) -> Result<(ManifestEntry, usize)> {
        for _ in 0..MAX_PUBLISH_ATTEMPTS {
            let (mut manifest, etag) = self.load_manifest().await?;
            self.ensure_latest_drain(drained.number)?;
            // Decided before building: every block and the footer bind this
            // key into their own AAD (see `sstable`'s module doc), so `build`
            // needs to know it up front, not after sealing.
            let (key, flushed_at_ms) = sstable::new_object_key(&self.root, now_ms(self.backend.as_ref()).await)?;
            let (object, meta) = sstable::build(
                &self.cipher,
                &key,
                self.schema.as_ref(),
                drained.rows.entries(),
                self.rows_per_block,
            )?;
            let entry = ManifestEntry {
                key: key.clone(),
                min_key: meta.min_key,
                max_key: meta.max_key,
                byte_len: meta.byte_len,
                footer_len: meta.footer_len,
                level: 0, // full-tiered compaction only -- see `compactor`'s module doc
                flushed_at_ms,
            };
            manifest.sstables.push(entry.clone());
            // Another writer's flush may have come in between, or one of this
            // handle's own that it was told had failed.
            let flushes = manifest::flushes_after(manifest.generation.flushes)?;
            if let Err(replaced) = manifest::ensure_not_replaced(&self.root, &manifest, self.writer) {
                self.stop_writing();
                lock(&self.state).progress.shut_out();
                return Err(replaced);
            }
            manifest.generation = Generation {
                flushes,
                ..drained.generation
            };
            manifest::shorten_bounds(&mut manifest.sstables);
            manifest::ensure_fits(&self.root, &manifest)?;

            match self.backend.put_cas(&key, object, None).await? {
                Cas::Ok => {}
                // The key includes a millisecond timestamp plus 64 bits of
                // randomness -- a genuine collision here would mean a bug
                // elsewhere, not a race worth retrying (same reasoning
                // `crate::txn::run_with_publisher` already applies to its own
                // random transaction id).
                Cas::Conflict => anyhow::bail!("SSTable key collision at {key} (should never happen)"),
            }

            // Neither is what keeps the order, which the CAS below does: whoever opens
            // the table changes the manifest first. The handle may have been told
            // meanwhile that its lease is gone, and a writer of v0.7.x says that it has
            // the table in the lease only.
            self.ensure_writable()?;
            self.ensure_not_replaced().await?;
            // As above, before it is sent for nothing.
            self.ensure_latest_drain(drained.number)?;
            lock(&self.state).progress.offer(drained.number);
            // If this fails, the object stays in the bucket unreferenced
            // until a compaction sweeps it. Not deleted here: an error leaves
            // open whether the manifest was written after all.
            let listed = manifest::replace(
                self.backend.as_ref(),
                &self.cipher,
                &self.root,
                manifest,
                etag.as_deref(),
            )
            .await?;
            match listed {
                Cas::Ok => {
                    self.flushes.fetch_max(flushes, Ordering::Relaxed);
                    return Ok((entry, meta.row_count));
                }
                Cas::Conflict => continue,
            }
        }
        crate::error::fail!(
            Conflict,
            "couldn't update the manifest at {} after {MAX_PUBLISH_ATTEMPTS} attempts (high contention)",
            self.root
        )
    }

    fn as_writer(&self) -> manifest::Writer {
        manifest::Writer {
            flushes: self.flushes.load(Ordering::Relaxed),
            generation: self.writer,
        }
    }

    /// `true` once this table's manifest has accumulated enough SSTables
    /// that [`Self::compact`] is worth its write amplification — see
    /// [`compactor::should_compact`] for the threshold. A caller (a
    /// periodic maintenance job) checks this on whatever schedule it likes;
    /// nothing here compacts on its own.
    pub async fn should_compact(&self) -> Result<bool> {
        let (manifest, _) = self.load_manifest().await?;
        Ok(compactor::should_compact(manifest.sstables.len()))
    }

    /// Merges every SSTable this table currently has into one, dropping
    /// tombstones — see [`compactor::compact`] for the full contract
    /// (including what happens to a concurrent flush/compaction, and why a
    /// merge with fewer than two SSTables is a no-op). Doesn't touch this
    /// `Table`'s own WAL or memtable at all: compaction only ever operates
    /// on what's already durable in the manifest, so it's equally valid to
    /// run from a separate maintenance process that never writes through
    /// this `Table` handle at all, with [`super::compact`].
    ///
    /// Fails with an [`ErrorKind::Conflict`], changing
    /// nothing, once another writer has opened the table.
    pub async fn compact(&self) -> Result<CompactionReport> {
        self.ensure_writable()?;
        compactor::compact_as(
            self.backend.as_ref(),
            &self.cipher,
            &self.root,
            self.schema.as_ref(),
            self.rows_per_block,
            self.as_writer(),
        )
        .await
    }

    /// Makes a table readable again whose SSTables hold blocks that every read
    /// and [`Self::compact`] refuse with "expands past the decompression limit".
    /// Up to v0.6.3 a flush or a compaction could write them, from rows that
    /// compress very well (see [`Cipher::open_oversized`]); no row was lost.
    ///
    /// If there is any, all the SSTables are merged into one that reads as
    /// usual, exactly as [`Self::compact`] does and with the same guarantees:
    /// the old ones are deleted only once the new one is listed. Otherwise
    /// nothing is written (`sstables_after == sstables_before`), so this can be
    /// run on every table, though it reads them whole to find out.
    ///
    /// `max_block_bytes` is what one block may take up decompressed. v0.6.3 put
    /// up to [`TableConfig::rows_per_block`] rows in a block whatever their size,
    /// and each byte of an untyped row takes one or two. With encryption
    /// disabled it is also how much memory a crafted block can make this use.
    ///
    /// # Errors
    ///
    /// Changing nothing, when a block needs more than `max_block_bytes`, or
    /// can't be read for any other reason; and in the cases where
    /// [`Self::compact`] fails.
    pub async fn recover_oversized(&self, max_block_bytes: usize) -> Result<CompactionReport> {
        self.ensure_writable()?;
        compactor::recover_oversized(
            self.backend.as_ref(),
            &self.cipher,
            &self.root,
            self.schema.as_ref(),
            self.rows_per_block,
            self.as_writer(),
            max_block_bytes,
        )
        .await
    }
}

/// For what is never left halfway, a panic aside: a job makes all of its changes.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The end of `step`, something that the log does in jobs. Within one, it has them done on the spot.
fn here<T>(step: impl Future<Output = Result<T>>) -> Result<T> {
    step.now_or_never()
        .unwrap_or_else(|| Err(anyhow::anyhow!("a step on the log didn't end within its job")))
}

/// Makes this the writer of the table: accepts `log` against the manifest there is, and
/// stores a manifest that names this writer in place of that same one. Returns its
/// generation.
///
/// The rows acknowledged afterwards are newer than everything an earlier writer
/// published, because it can't publish any more: its next CAS finds another manifest,
/// and that one says why. If one of its flushes comes first, this is the CAS that fails,
/// and the log has to be accepted again, against what that flush published.
async fn take_over(config: &TableConfig, log: &mut RecoveredWal, lease: &mut WriterLease) -> Result<Generation> {
    let backend = config.backend.as_ref();
    for _ in 0..MAX_PUBLISH_ATTEMPTS {
        // A cached one is what another process may have replaced.
        manifest::evict(backend, &config.root);
        let (mut manifest, etag) = manifest::load(backend, &config.cipher, &config.root).await?;
        manifest.generation = settle_generation(log, &manifest.generation, lease)
            .await
            .with_context(|| format!("{}: opening the log {}", config.root, config.wal_path.display()))?;
        let generation = manifest.generation;
        let taken = manifest::replace(backend, &config.cipher, &config.root, manifest, etag.as_deref())
            .await
            .with_context(|| format!("{}: shutting out earlier writers", config.root))?;
        if taken == Cas::Ok {
            return Ok(generation);
        }
    }
    crate::error::fail!(
        Conflict,
        "{}: the manifest kept changing while the table was being opened ({MAX_PUBLISH_ATTEMPTS} attempts)",
        config.root
    )
}

/// Refuses a log with rows the table has moved past, given the `published`
/// generation its manifest is at, and leaves one it accepts saying what its next
/// rows follow, which it returns. Gives `lease` its generation, which goes into the
/// log first and is for the caller to record in the bucket.
async fn settle_generation(
    log: &mut RecoveredWal,
    published: &Generation,
    lease: &mut WriterLease,
) -> Result<Generation> {
    if log.follows.is_empty() {
        // What a log without marks follows anyway.
        log.follows.push(Generation::default());
    } else {
        ensure_current(log, published, lease)?;
    }
    let last_writer = log.follows.last().map_or(0, |generation| generation.writer);
    let latest = last_writer.max(published.writer);
    let writer = lease.outrank(latest);
    // Two writers under one generation wouldn't shut each other out.
    crate::error::check!(
        Corrupt,
        writer > latest,
        "the writer generation {latest} leaves none after it: no clock gives that, so the stored one is damaged"
    );
    if log.rows.is_empty() {
        log.wal.reset().await?;
    }
    let mark = Generation { writer, ..*published };
    log.wal.append_mark(&mark).await?;
    // Settled again, the log has to pass for its own what this writer stored if it was
    // told otherwise.
    log.follows.push(mark);
    Ok(mark)
}

/// Keeps downloads away from the log of `config` and what goes with it: its lock, a rotation,
/// damaged copies. Only those, as the directory is the caller's and may hold anything else.
fn keep_log_out(config: &TableConfig) {
    let Some(name) = config.wal_path.file_name() else {
        return;
    };
    let dir = config.wal_path.parent().unwrap_or(Path::new(""));
    blocking::keep_out(dir, Reach::Named(name.to_os_string()));
}

fn ensure_current(log: &RecoveredWal, published: &Generation, lease: &WriterLease) -> Result<()> {
    let known = log.follows.iter().any(|generation| generation.is_same_flush(published));
    let last_writer = log.follows.last().map_or(0, |generation| generation.writer);
    if let Some(oldest) = log.follows.first().filter(|_| !known) {
        // The table was at `oldest` once, so a manifest that isn't past it and
        // isn't one the log knows comes from before.
        crate::error::check!(
            Corrupt,
            published.flushes > oldest.flushes,
            "it follows flush {} and the table has an older manifest, at flush {}: someone put that one back, or \
             deleted the newer one. Going on would lose what was flushed since. If it was restored on purpose, move \
             the file away to open the table as it is",
            oldest.flushes,
            published.flushes
        );
        // Whoever that writer is: in v0.7.x one replaced already could still publish,
        // rows newer than these included.
        crate::error::check!(
            Conflict,
            log.rows.is_empty(),
            "it holds {} row(s) written before a flush that didn't come from it (the table is at flush {}): another \
             writer has published since, or this is an old copy of the log. Replaying it would put them over newer \
             rows. Table::read_log returns them; move the file away to open the table without them",
            log.rows.len(),
            published.flushes
        );
    }
    // Zero is a log from a version that didn't say, or didn't without a lease:
    // nothing to compare.
    if last_writer != 0 && !log.rows.is_empty() {
        // Both say it. The lease is what v0.7.x writes, and the manifest is what is left
        // if somebody deletes the lease.
        let last_opened = lease.last_opened().max(published.writer);
        crate::error::check!(
            Conflict,
            last_opened <= last_writer,
            "it holds {} row(s) written under writer generation {last_writer}, and another writer has had the table \
             since, under {}. Replaying it would put them over that one's rows. Table::read_log returns them; \
             move the file away to open the table without them",
            log.rows.len(),
            last_opened
        );
    }
    Ok(())
}

fn mem_value_to_get_result(value: MemValue) -> Option<Vec<u8>> {
    match value {
        MemValue::Put(bytes) => Some(bytes),
        MemValue::Tombstone => None,
    }
}

/// Searches one SSTable for `key`: fetches and opens just its footer (one
/// `get_range`), consults the bloom filter to possibly skip the whole table
/// with zero further requests, binary-searches the block index for the one
/// block that could hold `key`, and fetches and opens just that block (a
/// second `get_range`) -- never the SSTable's full object.
async fn lookup_in_sstable(
    backend: &dyn Backend,
    cipher: &Cipher,
    schema: Option<&Schema>,
    entry: &ManifestEntry,
    key: &[u8],
) -> Result<Option<MemValue>> {
    let footer_offset = entry
        .byte_len
        .checked_sub(8)
        .and_then(|n| n.checked_sub(entry.footer_len))
        .ok_or_else(|| {
            ErrorKind::Corrupt.tag(anyhow::anyhow!(
                "{}: manifest entry's byte_len/footer_len is corrupt",
                entry.key
            ))
        })?;
    let sealed_footer = backend
        .get_range(&entry.key, footer_offset, entry.footer_len)
        .await
        .with_context(|| format!("fetching footer of {}", entry.key))?;
    let (bloom, block_index) = sstable::open_footer_bytes(cipher, &entry.key, &sealed_footer)?;
    if bloom.is_some_and(|bloom| !bloom.contains(key)) {
        return Ok(None); // definitely not in this table -- zero further requests
    }

    // Blocks are non-overlapping and sorted by key (see `sstable`'s module
    // doc), so the candidate is the last block whose min_key <= key --
    // `partition_point` finds the first index where that's no longer true,
    // one past the candidate.
    let candidate_idx = block_index.partition_point(|b| b.min_key.as_slice() <= key);
    if candidate_idx == 0 {
        return Ok(None); // key is smaller than every block's min_key
    }
    let block_idx = candidate_idx - 1;
    let candidate = &block_index[block_idx];
    if key > candidate.max_key.as_slice() {
        return Ok(None); // falls in a gap -- can't happen with contiguous data, but a real answer either way
    }

    let sealed_block = backend
        .get_range(&entry.key, candidate.offset, candidate.len as u64)
        .await
        .with_context(|| format!("fetching block {block_idx} of {}", entry.key))?;
    let rows = sstable::decode_block(cipher, &entry.key, schema, block_idx, &sealed_block)?;
    Ok(rows.into_iter().find(|(k, _)| k.as_slice() == key).map(|(_, v)| v))
}

/// [`Table::scan`]'s per-SSTable half: fetches the footer (one `get_range`,
/// same as [`lookup_in_sstable`]), then fetches and decodes only the blocks
/// whose `[min_key, max_key]` could contain something in `[start, end)` --
/// blocks are non-overlapping and sorted (see `sstable`'s module doc), so
/// this is a contiguous run, found and walked without ever touching a block
/// outside it. `older` is what the scan got from the SSTables before this one:
/// the rows a block here may be hiding.
async fn scan_sstable(
    backend: &dyn Backend,
    cipher: &Cipher,
    schema: Option<&Schema>,
    entry: &ManifestEntry,
    (start, end): (Option<&[u8]>, Option<&[u8]>),
    predicates: &[query::Predicate],
    older: &BTreeMap<LsmKey, MemValue>,
) -> Result<Vec<(LsmKey, MemValue)>> {
    let footer_offset = entry
        .byte_len
        .checked_sub(8)
        .and_then(|n| n.checked_sub(entry.footer_len))
        .ok_or_else(|| {
            ErrorKind::Corrupt.tag(anyhow::anyhow!(
                "{}: manifest entry's byte_len/footer_len is corrupt",
                entry.key
            ))
        })?;
    let sealed_footer = backend
        .get_range(&entry.key, footer_offset, entry.footer_len)
        .await
        .with_context(|| format!("fetching footer of {}", entry.key))?;
    let (_, block_index) = sstable::open_footer_bytes(cipher, &entry.key, &sealed_footer)?;

    // First block that could hold anything >= start: the first whose
    // max_key doesn't sort strictly before start.
    let first_idx = match start {
        Some(start) => block_index.partition_point(|b| b.max_key.as_slice() < start),
        None => 0,
    };

    let mut rows = Vec::new();
    for (block_idx, block) in block_index.iter().enumerate().skip(first_idx) {
        if let Some(end) = end
            && block.min_key.as_slice() >= end
        {
            break; // this and every later block start at or after `end` -- nothing further overlaps
        }
        // Phase 8: a predicate this block's own column_stats definitively
        // rules out means the block never gets fetched at all -- an
        // out-of-range predicate column index (`.get` returns `None`) or a
        // block with no stats for that column just means "can't decide,"
        // never "prune."
        let nothing_matches = predicates.iter().any(|predicate| {
            block
                .column_stats
                .get(predicate.column())
                .is_some_and(|stats| predicate.cannot_match(stats))
        });
        // Its rows and tombstones still replace older ones: skipping it while
        // one of those is in the result would bring the replaced value back.
        if nothing_matches && !has_key_between(older, &block.min_key, &block.max_key) {
            continue;
        }
        let sealed_block = backend
            .get_range(&entry.key, block.offset, block.len as u64)
            .await
            .with_context(|| format!("fetching block {block_idx} of {}", entry.key))?;
        let decoded = sstable::decode_block(cipher, &entry.key, schema, block_idx, &sealed_block)?;
        rows.extend(decoded.into_iter().filter(|(key, _)| {
            start.is_none_or(|start| key.as_slice() >= start) && end.is_none_or(|end| key.as_slice() < end)
        }));
    }
    Ok(rows)
}

fn has_key_between(rows: &BTreeMap<LsmKey, MemValue>, min: &[u8], max: &[u8]) -> bool {
    rows.range::<[u8], _>((Bound::Included(min), Bound::Unbounded))
        .next()
        .is_some_and(|(key, _)| key.as_slice() <= max)
}

#[cfg(test)]
#[path = "../../tests/unit/lsm/table.rs"]
mod tests;
