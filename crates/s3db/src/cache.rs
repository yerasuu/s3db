//! Two independent caches, deliberately not one: [`CachedBackend`] caches
//! raw bytes+etag at the [`crate::backend::Backend`] level (reusable across
//! any `Collection`/`SecondaryIndex` touching the same key, never holds
//! decrypted material); [`TypedCache`] is the opt-in alternative a single
//! `Collection` can choose instead, caching the decrypted, deserialized `T`
//! itself (faster, but only reusable by that one collection). See each
//! type's own doc comment for when to reach for which.
//!
//! [`CachedBackend`] is a **write-through** cache: a confirmed `put_cas`
//! reads the key back from the driver and caches what it gets (see
//! [`CachedBackend::put_cas`]) instead of merely invalidating. That is one
//! extra `get` per write, so that the next read can be served from the cache. There is
//! deliberately no write-*back* mode -- `put_cas` is this crate's only write
//! primitive and its whole point is a real compare-and-swap outcome
//! (`Cas::Ok`/`Cas::Conflict`) that WAL/lease/manifest code elsewhere
//! depends on being true; a cache that answered `Ok` before the driver
//! confirmed it would hand out a fake CAS result and let two concurrent
//! writers both believe they won.
//!
//! # What a cached read may miss
//!
//! Within one [`CachedBackend`], a read that starts after a write returned
//! sees that write. Nothing tells it about writes made anywhere else --
//! another process, another `CachedBackend`, or the driver used directly --
//! so for up to [`CacheConfig::ttl`] a `get` can return a version of the key
//! that has since been replaced or deleted (or report as absent a key that has
//! since been created). A caller that learns of such a write can end that early
//! with [`Backend::evict`]. [`crate::resilience::build_resilient_backend`] always
//! puts this cache in the stack, so that applies to every deployment with more
//! than one process.
//!
//! A write through this cache that returns an error, doesn't confirm every
//! delete, or is abandoned by its caller may still be applied later, and nothing
//! says when. Its keys are then left out of the cache for [`CacheConfig::ttl`].
//! One that lands after that is, for this cache, a write made elsewhere: what
//! was read before it can be served for up to a `ttl` more.
//!
//! `put_cas`/`delete_cas` are unaffected in outcome: the driver compares the
//! etag, a stale one is a `Conflict`, and the conflict drops the stale entry
//! so the retry reads the current version. What is *not* safe is acting on a
//! `get` alone -- checking a permission, or confirming that something is still
//! there before an unconditional `delete`. Read those with
//! [`Backend::get_uncached`].

use crate::backend::{Backend, Cas, DeleteOutcome};
use crate::blocking::{self, Reach};
use crate::redb_file::{self, Handle, Lease, SIDE_FILE_CACHE_BYTES, Unsynced};
use anyhow::{Context, Result};
use redb::{ConcurrencyMode, Database, ReadableDatabase, ReadableTable, TableDefinition};
use std::fs::File;
use std::hash::{BuildHasher, Hash, Hasher, RandomState};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};
use tempfile::TempPath;

const CACHE_TABLE: TableDefinition<u64, &[u8]> = TableDefinition::new("cache");
const CACHE_DB_FILENAME: &str = "s3db-cache.redb";

/// Where [`CachedBackend`] keeps its bytes. All are size-capped the same way
/// (see [`CacheConfig`]) and all start empty; the only difference is what an
/// insert/hit costs and where the bytes sit.
///
/// The on-disk backings put everything in a subdirectory of `dir` that belongs
/// to one [`CachedBackend`] alone, readable only by its user, and remove it
/// when dropped. So several processes can share a `dir` -- each with its own
/// copy, up to its own `max_bytes` -- and other files in it are left alone.
/// What a killed process leaves behind is removed by the next cache to start
/// on the same `dir`.
///
/// Those with a `dir` are built with [`CacheBacking::disk`] and
/// [`CacheBacking::redb`]: a later release can then add a field without breaking
/// the callers.
#[derive(Debug, Clone, PartialEq, Eq, Default, serde::Serialize, serde::Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", from = "CacheBackingKeys")]
#[non_exhaustive]
pub enum CacheBacking {
    /// In memory, no filesystem I/O of its own.
    #[default]
    Memory,
    /// One file per cached object, so `max_bytes` can be sized well past
    /// what's comfortable to hold in the process's own RAM (a "cache local
    /// hasta 1GB" in front of a remote driver is the motivating case), at the
    /// cost of a local disk write/read per miss/insert instead of a `Vec<u8>`
    /// clone. The files are never synced, as nothing reads them once the process ends. One that can't be
    /// read, or gives back other bytes than were stored, is dropped, and the store is asked again.
    ///
    /// Versions up to 0.6.3 wrote `dir/<key>` directly and wiped `dir` on
    /// start. Those files can't be told apart from anyone else's, so they are
    /// not removed: delete them by hand once after upgrading.
    #[non_exhaustive]
    Disk { dir: PathBuf },
    /// Same eviction/TTL bookkeeping as `Disk`, but the bytes live as rows in
    /// one `s3db-cache.redb` file instead of one file each, with some 8 MiB of it in
    /// memory. The file is never synced, as nothing reads it once the process ends. If a read or write of it
    /// fails, or gives back other bytes than were stored, the cache starts again empty. The option once a
    /// cache is sized past a few thousand entries, where a file per object
    /// (and removing them all at the end) stops being free. No CAS/version
    /// logic -- a cache has nothing to compare-and-swap against, unlike
    /// [`crate::RedbBackend`].
    #[non_exhaustive]
    Redb { dir: PathBuf },
}

impl CacheBacking {
    /// A [`CacheBacking::Disk`] in `dir`.
    pub fn disk(dir: impl Into<PathBuf>) -> Self {
        CacheBacking::Disk { dir: dir.into() }
    }

    /// A [`CacheBacking::Redb`] in `dir`.
    pub fn redb(dir: impl Into<PathBuf>) -> Self {
        CacheBacking::Redb { dir: dir.into() }
    }
}

/// What [`CacheBacking`] is read through: serde lets a unit variant of a tagged
/// enum carry any key, and only a struct variant refuses them.
#[derive(serde::Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum CacheBackingKeys {
    Memory {},
    Disk { dir: PathBuf },
    Redb { dir: PathBuf },
}

impl From<CacheBackingKeys> for CacheBacking {
    fn from(keys: CacheBackingKeys) -> Self {
        match keys {
            CacheBackingKeys::Memory {} => CacheBacking::Memory,
            CacheBackingKeys::Disk { dir } => CacheBacking::Disk { dir },
            CacheBackingKeys::Redb { dir } => CacheBacking::Redb { dir },
        }
    }
}

/// The default of [`CacheConfig::max_bytes`].
const DEFAULT_CACHE_MAX_BYTES: usize = 256 * 1024 * 1024;

/// Sizing for either cache. `max_entries` bounds the number of entries in both.
/// `max_bytes` bounds the bytes [`CachedBackend`] holds, enforced on every
/// insert, and an object larger than it is not cached; [`TypedCache`] ignores
/// it. It is 256 MiB unless set: 10,000 objects of up to
/// [`crate::payload::MAX_OBJECT_BYTES`] would otherwise take about 2.5 GiB.
/// `None` removes the bound.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(default, deny_unknown_fields)]
#[non_exhaustive]
pub struct CacheConfig {
    pub max_entries: usize,
    pub max_bytes: Option<usize>,
    /// How long after it was read an object may still be served, and so how
    /// long a write made by another process can go unnoticed (see this
    /// module's doc). Zero never serves a cached object.
    /// `ttl_ms` in a config file — see `crate::serde_duration`.
    #[serde(rename = "ttl_ms", with = "crate::serde_duration")]
    pub ttl: Duration,
    pub backing: CacheBacking,
}

impl CacheConfig {
    /// Sets [`Self::max_entries`].
    #[must_use]
    pub fn with_max_entries(mut self, max_entries: usize) -> Self {
        self.max_entries = max_entries;
        self
    }

    /// Sets [`Self::max_bytes`].
    #[must_use]
    pub fn with_max_bytes(mut self, max_bytes: Option<usize>) -> Self {
        self.max_bytes = max_bytes;
        self
    }

    /// Sets [`Self::ttl`].
    #[must_use]
    pub fn with_ttl(mut self, ttl: Duration) -> Self {
        self.ttl = ttl;
        self
    }

    /// Sets [`Self::backing`].
    #[must_use]
    pub fn with_backing(mut self, backing: CacheBacking) -> Self {
        self.backing = backing;
        self
    }
}

impl Default for CacheConfig {
    fn default() -> Self {
        CacheConfig {
            max_entries: 10_000,
            max_bytes: Some(DEFAULT_CACHE_MAX_BYTES),
            ttl: Duration::from_secs(30),
            backing: CacheBacking::default(),
        }
    }
}

/// Slots in [`Index::writes`] and [`Index::unconfirmed`]. Keys share them by
/// hash, so both stay a fixed size however many keys pass through; two keys
/// colliding only costs inserts that could have been kept.
const WRITE_SLOTS: usize = 256;

/// One cached object. `body` is whatever the backing needs to find the bytes
/// again, and never changes once it is here: a newer version of the key gets
/// a new `body`, so an entry can't end up pairing one version's bytes with
/// another version's etag.
struct Entry<B> {
    body: B,
    etag: Option<String>,
    size: usize,
    /// When the driver read that produced this entry *began*. Counting the
    /// TTL from its end would let a slow read serve bytes older than the TTL
    /// promises.
    read_at: Instant,
}

/// Taken before reading the driver and presented with what was read, so
/// [`Index::insert`] can tell whether this process wrote the key meanwhile.
struct ReadTicket {
    writes: u64,
    started: Instant,
}

/// The bookkeeping [`TypedCache`] and all three backings share, always behind one lock:
/// invalidating a key and refusing the reads it overtook have to be a single
/// step.
struct Index<B> {
    entries: lru::LruCache<String, Entry<B>>,
    total_bytes: usize,
    writes: [u64; WRITE_SLOTS],
    /// When a write that may still land was last given up on.
    unconfirmed: [Option<Instant>; WRITE_SLOTS],
    ttl: Duration,
    /// Bodies no entry refers to any more, for the backing to dispose of
    /// after releasing the lock.
    dead: Vec<B>,
}

impl<B: Clone> Index<B> {
    fn new(config: &CacheConfig) -> Self {
        let capacity = std::num::NonZeroUsize::new(config.max_entries).unwrap_or(std::num::NonZeroUsize::MIN);
        Index {
            entries: lru::LruCache::new(capacity),
            total_bytes: 0,
            writes: [0; WRITE_SLOTS],
            unconfirmed: [None; WRITE_SLOTS],
            ttl: config.ttl,
            dead: Vec::new(),
        }
    }

    fn slot(key: &str) -> usize {
        let mut hasher = std::hash::DefaultHasher::new();
        key.hash(&mut hasher);
        (hasher.finish() % WRITE_SLOTS as u64) as usize
    }

    fn begin_read(&self, key: &str) -> ReadTicket {
        ReadTicket {
            writes: self.writes[Self::slot(key)],
            started: Instant::now(),
        }
    }

    fn lookup(&mut self, key: &str) -> Option<(B, Option<String>)> {
        let hit = self.entries.get(key)?;
        if hit.read_at.elapsed() >= self.ttl {
            self.discard(key);
            return None;
        }
        Some((hit.body.clone(), hit.etag.clone()))
    }

    /// Whether what a read brought back may be cached: not if this process
    /// has written the key since the read began, not within a TTL of a write
    /// left unconfirmed, and not over an entry whose own read began later.
    fn accepts(&self, key: &str, ticket: &ReadTicket) -> bool {
        let slot = Self::slot(key);
        self.writes[slot] == ticket.writes
            && self.unconfirmed[slot].is_none_or(|at| ticket.started.saturating_duration_since(at) >= self.ttl)
            && self
                .entries
                .peek(key)
                .is_none_or(|current| current.read_at <= ticket.started)
    }

    /// [`Self::accepts`] for an object of `size` bytes. One over `max_bytes`
    /// would push every other entry out before going itself, so it is refused
    /// here. It still supersedes what is cached, and the reads in flight that
    /// could bring that older value back.
    fn admits(&mut self, key: &str, ticket: &ReadTicket, size: usize, max_bytes: Option<usize>) -> bool {
        if !self.accepts(key, ticket) {
            return false;
        }
        if max_bytes.is_some_and(|max| size > max) {
            self.invalidate(key);
            return false;
        }
        true
    }

    fn insert(
        &mut self,
        key: &str,
        ticket: &ReadTicket,
        body: B,
        size: usize,
        etag: Option<String>,
        max_bytes: Option<usize>,
    ) {
        if !self.admits(key, ticket, size, max_bytes) {
            self.dead.push(body);
            return;
        }
        let entry = Entry {
            body,
            etag,
            size,
            read_at: ticket.started,
        };
        self.total_bytes += size;
        if let Some((_, replaced)) = self.entries.push(key.to_string(), entry) {
            self.retire(replaced);
        }
        while max_bytes.is_some_and(|max| self.total_bytes > max) {
            let Some((_, evicted)) = self.entries.pop_lru() else {
                break;
            };
            self.retire(evicted);
        }
    }

    /// The key was, or may have been, written: drops its entry and every read
    /// of it still on its way here.
    fn invalidate(&mut self, key: &str) {
        let writes = &mut self.writes[Self::slot(key)];
        *writes = writes.wrapping_add(1);
        self.discard(key);
    }

    /// [`Self::invalidate`] for a write that may be applied after this: what is
    /// read from now on may still be the value it replaces.
    fn invalidate_unconfirmed(&mut self, key: &str) {
        self.invalidate(key);
        self.unconfirmed[Self::slot(key)] = Some(Instant::now());
    }

    /// Drops `key`'s entry if `is_lost` recognises its body: by the time a
    /// caller finds the bytes gone, the key may have a new entry.
    fn discard_lost(&mut self, key: &str, is_lost: impl FnOnce(&B) -> bool) {
        if self.entries.peek(key).is_some_and(|entry| is_lost(&entry.body)) {
            self.discard(key);
        }
    }

    fn discard(&mut self, key: &str) {
        if let Some(entry) = self.entries.pop(key) {
            self.retire(entry);
        }
    }

    /// Every body is gone. The reads on their way here are still good.
    fn forget_all(&mut self) {
        self.entries.clear();
        self.total_bytes = 0;
        self.dead.clear();
    }

    fn retire(&mut self, entry: Entry<B>) {
        self.total_bytes = self.total_bytes.saturating_sub(entry.size);
        self.dead.push(entry.body);
    }
}

/// Every critical section leaves the index usable, so a panic in one must not
/// turn each later cache access into another.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// For backings whose bodies dispose of themselves when dropped: runs `f`,
/// then drops the dead bodies with the lock already released.
fn with_index<B, R>(index: &Mutex<Index<B>>, f: impl FnOnce(&mut Index<B>) -> R) -> R {
    let mut guard = lock(index);
    let result = f(&mut guard);
    let dead = std::mem::take(&mut guard.dead);
    drop(guard);
    drop(dead);
    result
}

const INSTANCE_PREFIX: &str = "s3db-cache-";
const INSTANCE_LOCK: &str = "in-use.lock";
const REGISTRY_LOCK: &str = ".s3db-cache.lock";

/// This instance's own subdirectory of the configured one, removed on drop.
///
/// The index is private to one [`CachedBackend`], so its bytes have to be as
/// well: instances sharing files would serve each other's bytes under their
/// own etags. A subdirectory also means nothing in the configured directory
/// is deleted unless a cache put it there.
///
/// Whatever creates files in it has a share: done after the removal, that would bring
/// the directory back, with no lock.
struct InstanceDir {
    dir: tempfile::TempDir,
    /// Locked for as long as this instance lives. The kernel releases it even
    /// after a crash, which is how a later start tells leftovers from a
    /// running neighbour.
    _in_use: File,
}

impl InstanceDir {
    fn create(parent: &Path) -> Result<Self> {
        std::fs::create_dir_all(parent).with_context(|| format!("creating {}", parent.display()))?;
        // Held across both the scan and the creation: otherwise a scan could
        // find a new instance's directory before its lock was taken and
        // delete it as abandoned.
        let registry_path = parent.join(REGISTRY_LOCK);
        let registry = File::create(&registry_path).with_context(|| format!("creating {}", registry_path.display()))?;
        let abandoned = match registry.lock() {
            Ok(()) => abandoned_instances(parent),
            Err(e) => {
                tracing::warn!(target: "s3db::cache", dir = %parent.display(), error = %e, "can't lock the cache dir, leaving old caches in place");
                Vec::new()
            }
        };

        let mut builder = tempfile::Builder::new();
        builder.prefix(INSTANCE_PREFIX);
        use std::os::unix::fs::PermissionsExt;
        builder.permissions(std::fs::Permissions::from_mode(0o700));
        let dir = builder
            .tempdir_in(parent)
            .with_context(|| format!("creating a cache directory in {}", parent.display()))?;
        let in_use = File::create(dir.path().join(INSTANCE_LOCK))
            .with_context(|| format!("creating the lock of {}", dir.path().display()))?;
        if let Err(e) = in_use.try_lock() {
            tracing::warn!(target: "s3db::cache", dir = %dir.path().display(), error = %e, "can't lock this cache's own dir");
        }
        // Released before deleting, which can take long for a large cache;
        // each leftover's own lock keeps other starts away from it.
        drop(registry);
        for (path, _held) in abandoned {
            if let Err(e) = std::fs::remove_dir_all(&path) {
                tracing::warn!(target: "s3db::cache", dir = %path.display(), error = %e, "couldn't remove an abandoned cache dir");
            }
        }
        Ok(InstanceDir { dir, _in_use: in_use })
    }

    fn path(&self) -> &Path {
        self.dir.path()
    }
}

/// Cache directories under `parent` whose instance is gone, each with its
/// lock now held by us. One with no lock file never finished starting or was
/// already being removed.
fn abandoned_instances(parent: &Path) -> Vec<(PathBuf, Option<File>)> {
    let Ok(entries) = std::fs::read_dir(parent) else {
        return Vec::new();
    };
    entries
        .filter_map(Result::ok)
        .filter(|entry| entry.file_type().is_ok_and(|kind| kind.is_dir()))
        .filter(|entry| entry.file_name().to_string_lossy().starts_with(INSTANCE_PREFIX))
        .filter_map(|entry| {
            let path = entry.path();
            match File::open(path.join(INSTANCE_LOCK)) {
                Ok(lock) => lock.try_lock().is_ok().then_some((path, Some(lock))),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => Some((path, None)),
                Err(_) => None,
            }
        })
        .collect()
}

/// The file of an object, and what it takes to know the object again. This part is in memory, so whatever
/// becomes of the file, no other bytes pass for those of the object.
struct BodyFile {
    path: TempPath,
    len: u64,
    sum: u64,
}

impl BodyFile {
    fn read(&self, sums: &RandomState) -> Result<Vec<u8>> {
        // No more than was stored, or whatever made it grow would decide how much goes to memory.
        let read = blocking::read_up_to_here(&self.path, self.len);
        let body = read.with_context(|| format!("reading {}", self.path.display()))?;
        body.filter(|body| body.len() as u64 == self.len && sums.hash_one(body) == self.sum)
            .with_context(|| format!("{} has other bytes than were stored", self.path.display()))
    }
}

/// Writes one body to a new file in `dir`. No fsync, unlike
/// `local::files::write_atomic`: that driver IS the source of truth,
/// this is a cache and starts empty anyway, so there is nothing a power cut
/// could lose. What the disk doesn't give back as it was is told by [`BodyFile::read`].
fn write_body(dir: &Path, bytes: &[u8], sums: &RandomState) -> Result<BodyFile> {
    ensure_dir(dir)?;
    let mut file = tempfile::Builder::new()
        .prefix("entry-")
        .tempfile_in(dir)
        .with_context(|| format!("creating a file in {}", dir.display()))?;
    file.write_all(bytes)
        .with_context(|| format!("writing {}", file.path().display()))?;
    Ok(BodyFile {
        path: file.into_temp_path(),
        len: bytes.len() as u64,
        sum: sums.hash_one(bytes),
    })
}

/// Recreates `dir` if something cleaned it away (a tmp reaper), or the cache
/// would stay cold until the next restart.
fn ensure_dir(dir: &Path) -> Result<()> {
    let mut builder = std::fs::DirBuilder::new();
    builder.recursive(true);
    std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
    builder
        .create(dir)
        .with_context(|| format!("creating {}", dir.display()))
}

/// Where an object is in the file, and what it takes to know it again. This part is in memory, so whatever
/// becomes of the file, no other bytes pass for those of the object.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Row {
    number: u64,
    sum: u64,
}

/// The file of a [`CacheBacking::Redb`], created by the first insert.
///
/// It is never synced: it is in a directory of this instance alone, and a cache only goes by the index it has
/// in memory, so no other process ever takes a row from it, and after a crash the next one starts empty.
struct RedbCache {
    /// Shared with the blocking task that writes the row, so a caller
    /// that stops waiting can't leave a row no entry knows about.
    index: Arc<Mutex<Index<Row>>>,
    db: Handle<Box<Database>>,
    next_row: AtomicU64,
    sums: RandomState,
    /// Last, so that the file is closed before its directory goes.
    dir: Arc<InstanceDir>,
}

impl RedbCache {
    /// After a failure the cache starts again in a new file: reading the old one whole, as
    /// `redb` does to mend it, would cost more than what is in it, and on a full disk its room is
    /// what is missing.
    async fn lease(&self) -> Result<Lease<Box<Database>>> {
        let (dir, index) = (Arc::clone(&self.dir), Arc::clone(&self.index));
        self.db
            .lease(move || {
                // No other job has a row in hand, as each has a lease until its entry is there.
                lock(&index).forget_all();
                ensure_dir(dir.path())?;
                let path = dir.path().join(CACHE_DB_FILENAME);
                match std::fs::remove_file(&path) {
                    Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
                        return Err(e).with_context(|| format!("removing {}", path.display()));
                    }
                    Ok(()) | Err(_) => {}
                }
                let opening = || format!("opening {}", path.display());
                let file = File::options().read(true).write(true).create_new(true).open(&path);
                let file = Unsynced::new(file.with_context(opening)?);
                let db = redb_file::builder(ConcurrencyMode::ExclusiveWriter, SIDE_FILE_CACHE_BYTES)
                    .create_with_backend(file)
                    .with_context(opening)?;
                Ok(Box::new(db))
            })
            .await
    }

    async fn read(&self, row: Row) -> Result<Option<Vec<u8>>> {
        let sums = self.sums.clone();
        let read = move |db: &Database| {
            let body = read_row(db, row.number)?;
            if body.as_ref().is_some_and(|body| sums.hash_one(body) != row.sum) {
                anyhow::bail!("the file of the cache gave back other bytes than were stored");
            }
            Ok(body)
        };
        let done = self.lease().await?.run(move |db| read(db)).await;
        self.give_up_if_failed(done)
    }

    /// After any error: with one row lost there is no telling what else is, and the store has it all.
    fn give_up_if_failed<T>(&self, done: Result<T>) -> Result<T> {
        if done.is_err() {
            self.db.give_up();
        }
        done
    }

    /// Stores the bytes and then their entry, unless a later write of the key made them old.
    async fn insert(
        &self,
        key: String,
        ticket: ReadTicket,
        bytes: Vec<u8>,
        etag: Option<String>,
        max_bytes: Option<usize>,
    ) -> Result<()> {
        let (index, sums) = (Arc::clone(&self.index), self.sums.clone());
        let number = self.next_row.fetch_add(1, Ordering::Relaxed);
        let insert = move |db: &Database| {
            let row = Row {
                number,
                sum: sums.hash_one(&bytes),
            };
            let mut dead = std::mem::take(&mut lock(&index).dead);
            let written = write_row(db, row, &bytes, &dead);
            let mut index = lock(&index);
            if written.is_ok() {
                index.insert(&key, &ticket, row, bytes.len(), etag, max_bytes);
            } else {
                // It may be there all the same.
                dead.push(row);
                index.dead.extend(dead);
            }
            written
        };
        let done = self.lease().await?.run(|db| insert(db)).await;
        self.give_up_if_failed(done)
    }
}

/// Stores `body` as `row` and deletes `dead`, in one transaction so a churny
/// cache doesn't serialize an insert and its evictions against each other.
fn write_row(db: &Database, row: Row, body: &[u8], dead: &[Row]) -> Result<()> {
    let write_txn = db.begin_write().context("beginning cache write transaction")?;
    {
        let mut table = write_txn.open_table(CACHE_TABLE).context("opening cache table")?;
        table.insert(row.number, body).context("writing cache entry")?;
        for row in dead {
            table.remove(row.number).context("removing evicted cache entry")?;
        }
    }
    write_txn.commit().context("committing cache write")
}

fn read_row(db: &Database, row: u64) -> Result<Option<Vec<u8>>> {
    let table = db.begin_read()?.open_table(CACHE_TABLE)?;
    Ok(table.get(row)?.map(|body| body.value().to_vec()))
}

/// The actual storage behind [`CachedBackend`] -- see [`CacheBacking`] for
/// the choice between them. `dir`/`cache` are `None` when the directory couldn't be
/// set up: the cache then never populates, rather than making its construction
/// fallible.
enum Store {
    Memory {
        index: Mutex<Index<Vec<u8>>>,
    },
    Disk {
        /// The file deletes itself with its last reference, so one being read
        /// outlives its own eviction.
        index: Mutex<Index<Arc<BodyFile>>>,
        sums: RandomState,
        dir: Option<Arc<InstanceDir>>,
    },
    Redb {
        index: Arc<Mutex<Index<Row>>>,
        cache: Option<RedbCache>,
    },
}

impl Store {
    fn new(config: &CacheConfig) -> Self {
        let instance = |dir: &Path| {
            blocking::keep_out(dir, Reach::Below);
            InstanceDir::create(dir)
                .inspect_err(|e| {
                    tracing::warn!(target: "s3db::cache", dir = %dir.display(), error = %e, "failed to create the cache dir, caching nothing");
                })
                .ok()
        };
        match &config.backing {
            CacheBacking::Memory => Store::Memory {
                index: Mutex::new(Index::new(config)),
            },
            CacheBacking::Disk { dir } => Store::Disk {
                index: Mutex::new(Index::new(config)),
                sums: RandomState::new(),
                dir: instance(dir).map(Arc::new),
            },
            CacheBacking::Redb { dir } => {
                // Where versions up to 0.6.3 kept this cache. Nothing reads it
                // any more and it can be as large as the cache was.
                let _ = std::fs::remove_file(dir.join(CACHE_DB_FILENAME));
                let index = Arc::new(Mutex::new(Index::new(config)));
                let cache = instance(dir).map(|dir| RedbCache {
                    index: Arc::clone(&index),
                    db: Handle::default(),
                    next_row: AtomicU64::new(0),
                    sums: RandomState::new(),
                    dir: Arc::new(dir),
                });
                Store::Redb { index, cache }
            }
        }
    }

    fn begin_read(&self, key: &str) -> ReadTicket {
        match self {
            Store::Memory { index } => lock(index).begin_read(key),
            Store::Disk { index, .. } => lock(index).begin_read(key),
            Store::Redb { index, .. } => lock(index).begin_read(key),
        }
    }

    fn invalidate(&self, key: &str, confirmed: bool) {
        fn apply<B: Clone>(index: &mut Index<B>, key: &str, confirmed: bool) {
            if confirmed {
                index.invalidate(key);
            } else {
                index.invalidate_unconfirmed(key);
            }
        }
        match self {
            Store::Memory { index } => with_index(index, |index| apply(index, key, confirmed)),
            Store::Disk { index, .. } => with_index(index, |index| apply(index, key, confirmed)),
            // The row stays until the next insert's transaction takes it.
            Store::Redb { index, .. } => apply(&mut lock(index), key, confirmed),
        }
    }

    async fn get_fresh(&self, key: &str) -> Option<(Vec<u8>, Option<String>)> {
        match self {
            Store::Memory { index } => with_index(index, |index| index.lookup(key)),
            Store::Disk { index, sums, .. } => {
                let (file, etag) = with_index(index, |index| index.lookup(key))?;
                let (reading, sums) = (Arc::clone(&file), sums.clone());
                match blocking::run(move || reading.read(&sums))
                    .await
                    .map_err(Into::into)
                    .flatten()
                {
                    Ok(bytes) => Some((bytes, etag)),
                    // Cleared by hand or by a tmp reaper, or damaged: a miss.
                    Err(e) => {
                        tracing::debug!(target: "s3db::cache", key = %crate::redact::key(key), error = %e, "dropping a disk cache entry that can't be read back");
                        with_index(index, |index| {
                            index.discard_lost(key, |body| Arc::ptr_eq(body, &file));
                        });
                        None
                    }
                }
            }
            Store::Redb { index, cache } => {
                let cache = cache.as_ref()?;
                let (row, etag) = lock(index).lookup(key)?;
                match cache.read(row).await {
                    Ok(Some(bytes)) => Some((bytes, etag)),
                    // Unreadable, or replaced and deleted since the lookup.
                    _ => {
                        lock(index).discard_lost(key, |body| *body == row);
                        None
                    }
                }
            }
        }
    }

    /// Best-effort: the driver already has this object, so a failure to store
    /// it only leaves the key cold.
    async fn insert(
        &self,
        key: &str,
        ticket: ReadTicket,
        bytes: Vec<u8>,
        etag: Option<String>,
        max_bytes: Option<usize>,
    ) {
        let size = bytes.len();
        match self {
            Store::Memory { index } => {
                with_index(index, |index| index.insert(key, &ticket, bytes, size, etag, max_bytes));
            }
            Store::Disk { index, sums, dir } => {
                let Some(dir) = dir else { return };
                // Asked before writing too, so a refused object costs no I/O.
                if !with_index(index, |index| index.admits(key, &ticket, size, max_bytes)) {
                    return;
                }
                let (dir, sums) = (Arc::clone(dir), sums.clone());
                match blocking::run(move || write_body(dir.path(), &bytes, &sums)).await {
                    Ok(Ok(file)) => with_index(index, |index| {
                        index.insert(key, &ticket, Arc::new(file), size, etag, max_bytes);
                    }),
                    Ok(Err(e)) => {
                        tracing::warn!(target: "s3db::cache", key = %crate::redact::key(key), error = %e, "failed to write disk cache entry");
                    }
                    Err(e) => tracing::warn!(target: "s3db::cache", error = %e, "disk cache write task panicked"),
                }
            }
            Store::Redb { index, cache } => {
                let Some(cache) = cache else { return };
                if !lock(index).admits(key, &ticket, size, max_bytes) {
                    return;
                }
                if let Err(e) = cache.insert(key.to_string(), ticket, bytes, etag, max_bytes).await {
                    tracing::warn!(target: "s3db::cache", key = %crate::redact::key(key), error = %e, "failed to write redb cache entry");
                }
            }
        }
    }
}

/// A write on its way to the driver. Its keys are invalidated on drop, so that
/// a caller who stops waiting for it doesn't keep the old values.
struct PendingWrite<'a> {
    store: &'a Store,
    keys: Vec<&'a str>,
    confirmed: bool,
}

impl PendingWrite<'_> {
    /// `confirmed` is false when the answer leaves open that the write is
    /// still to be applied.
    fn finish(mut self, confirmed: bool) {
        self.confirmed = confirmed;
    }
}

impl Drop for PendingWrite<'_> {
    fn drop(&mut self) {
        for key in &self.keys {
            self.store.invalidate(key, self.confirmed);
        }
    }
}

/// A [`Backend`] decorator caching raw `get()` results (bytes + etag) across
/// requests -- unlike [`crate::request_cache::RequestCache`], which only
/// lives for one request/connection. Sits **below** any per-request cache
/// and **after** the real driver in a resilience stack (see
/// [`crate::resilience::build_resilient_backend`]): a cache entry here
/// never contains plaintext, only whatever bytes the driver itself would
/// have returned, so it's exactly as safe to share across every caller of
/// this `Backend` (any type, any `Collection`) as the driver's own
/// responses are.
///
/// Reusability across types sharing the same S3 key is the entire reason
/// this caches raw bytes rather than a decrypted, deserialized value -- see
/// [`TypedCache`] for the opt-in trade the other way.
pub struct CachedBackend {
    pub(crate) inner: Arc<dyn Backend>,
    config: CacheConfig,
    store: Store,
}

#[async_trait::async_trait]
impl crate::atomic::AtomicBackend for CachedBackend {
    /// Commits through the inner backend's transaction, then drops this
    /// cache's entry for every key the batch touched -- regardless of
    /// outcome, exactly as [`Backend::put_cas`] already does here, since a
    /// `BatchOutcome::Conflict` still means the stored value may have moved
    /// underneath us. Plain invalidation, not write-through: a batch has no
    /// single confirmed body per key to refresh the cache with.
    async fn commit_batch(&self, ops: Vec<crate::atomic::BatchOp>) -> Result<crate::atomic::BatchOutcome> {
        let touched: Vec<String> = ops.iter().map(|op| op.key().to_string()).collect();
        // `as_atomic` only claims this capability when the inner backend has
        // one, so this is unreachable unless a caller built the trait object
        // some other way.
        let inner = self
            .inner
            .as_atomic()
            .context("CachedBackend::commit_batch: the wrapped backend has no native transaction")?;
        let write = self.pending_write(touched.iter().map(String::as_str));
        let result = inner.commit_batch(ops).await;
        write.finish(result.is_ok());
        result
    }
}

impl std::fmt::Debug for CachedBackend {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CachedBackend")
            .field("inner", &self.inner)
            .field("config", &self.config)
            .finish()
    }
}

impl CachedBackend {
    pub fn new(inner: Arc<dyn Backend>, config: CacheConfig) -> Self {
        let store = Store::new(&config);
        CachedBackend { inner, config, store }
    }

    async fn get_fresh(&self, key: &str) -> Option<(Vec<u8>, Option<String>)> {
        self.store.get_fresh(key).await
    }

    /// Awaits `read`, a read of `key` below this cache that hasn't started yet,
    /// and caches the answer, unless a write
    /// through this cache overtook the read: its result is then still right
    /// for a caller that asked before the write, but not for the next one.
    async fn fetch(
        &self,
        key: &str,
        read: impl Future<Output = Result<(Vec<u8>, Option<String>)>>,
    ) -> Result<(Vec<u8>, Option<String>)> {
        let ticket = self.store.begin_read(key);
        let (bytes, etag) = read.await?;
        self.store
            .insert(key, ticket, bytes.clone(), etag.clone(), self.config.max_bytes)
            .await;
        Ok((bytes, etag))
    }

    fn pending_write<'a>(&'a self, keys: impl IntoIterator<Item = &'a str>) -> PendingWrite<'a> {
        PendingWrite {
            store: &self.store,
            keys: keys.into_iter().collect(),
            confirmed: false,
        }
    }
}

#[async_trait::async_trait]
impl Backend for CachedBackend {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    /// Claims the capability for *this* layer, not the driver's, whenever the
    /// driver has one -- see [`Backend::as_atomic`]. Handing out a bare inner
    /// reference would let a batch change keys this cache still holds stale
    /// entries for, which is the one bypass that turns into wrong reads
    /// rather than lost bookkeeping.
    fn as_atomic(&self) -> Option<&dyn crate::atomic::AtomicBackend> {
        self.inner
            .as_atomic()
            .map(|_| self as &dyn crate::atomic::AtomicBackend)
    }

    /// Forwarded, not claimed: a range scan populates nothing here, and
    /// bypassing a write-through cache on a read can't return anything
    /// staler than the cache itself holds.
    fn as_range(&self) -> Option<&dyn crate::range::RangeBackend> {
        self.inner.as_range()
    }

    fn as_spool(&self) -> Option<&crate::spool::SpooledBackend> {
        self.inner.as_spool()
    }

    fn max_list_bytes(&self) -> u64 {
        self.inner.max_list_bytes()
    }

    async fn hides_nested_keys(&self) -> Result<bool> {
        self.inner.hides_nested_keys().await
    }

    /// Below first: refilling from a cache under this one that still held
    /// the old entry would undo the eviction.
    fn evict(&self, key: &str) {
        self.inner.evict(key);
        self.store.invalidate(key, true);
    }

    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        if let Some(hit) = self.get_fresh(key).await {
            return Ok(hit);
        }
        self.fetch(key, self.inner.get(key)).await
    }

    /// Refreshes the entry too: serving the older one afterwards would take a
    /// caller back in time.
    async fn get_uncached(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.fetch(key, self.inner.get_uncached(key)).await
    }

    /// Write-through: once the driver actually confirms the write
    /// (`Cas::Ok`), a follow-up `get` refreshes the cache with the
    /// authoritative bytes+etag -- `Cas` itself carries neither (see the
    /// module doc for why guessing them isn't an option), so this costs one
    /// extra round trip on a write, in exchange for every read until the
    /// next eviction/TTL/write serving from the cache instead of hitting
    /// the driver again. `Conflict`/`Err` invalidate instead, same
    /// reasoning `RequestCache` uses: there's no confirmed body to cache,
    /// so a forced re-fetch on the next `get` is the only correct fallback.
    ///
    /// An SSTable of [`crate::db`] is not read back: it is up to 64 MiB and its
    /// engine reads it by range, which this cache passes through.
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        let write = self.pending_write([key]);
        let result = self.inner.put_cas(key, body, expected_etag).await;
        // Before the refresh, whose own read this would otherwise refuse.
        write.finish(result.is_ok());
        if matches!(result, Ok(Cas::Ok)) && !crate::db::is_sst_key(key) {
            // The write itself succeeded; failing to refresh only leaves the
            // key uncached.
            let _ = self.fetch(key, self.inner.get(key)).await;
        }
        result
    }

    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        let write = self.pending_write([key]);
        let result = self.inner.delete(key).await;
        write.finish(result.as_ref().is_ok_and(DeleteOutcome::all_confirmed));
        result
    }

    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        let write = self.pending_write(keys.iter().map(String::as_str));
        let result = self.inner.delete_many(keys).await;
        write.finish(result.as_ref().is_ok_and(DeleteOutcome::all_confirmed));
        result
    }

    /// Invalidates whatever the outcome: a `Conflict` means the stored value
    /// moved past what this cache may hold, an `Err` leaves it unknown.
    async fn delete_cas(&self, key: &str, expected_etag: &str) -> Result<Cas> {
        if crate::backend::is_reaching_own_driver() {
            return self.inner.delete_cas(key, expected_etag).await;
        }
        let write = self.pending_write([key]);
        let result = self.inner.delete_cas(key, expected_etag).await;
        write.finish(result.is_ok());
        result
    }

    async fn list_page(&self, prefix: &str, after: Option<&str>, limit: usize) -> Result<crate::backend::ListPage> {
        self.inner.list_page(prefix, after, limit).await
    }

    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        self.inner.list_prefix(prefix).await
    }

    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.inner.get_range(key, offset, len).await
    }

    /// Invalidates whatever the outcome, like [`Self::delete_cas`]; the body
    /// is not cached, being too large to buffer is why it is streamed.
    #[cfg(feature = "streaming")]
    async fn put_stream(&self, key: &str, source: &Path) -> Result<()> {
        let write = self.pending_write([key]);
        let result = self.inner.put_stream(key, source).await;
        write.finish(result.is_ok());
        result
    }

    #[cfg(feature = "streaming")]
    async fn get_stream(&self, key: &str, dest: &Path) -> Result<()> {
        self.inner.get_stream(key, dest).await
    }

    #[cfg(feature = "streaming")]
    async fn get_stream_to(&self, key: &str, dest: &mut (dyn tokio::io::AsyncWrite + Send + Unpin)) -> Result<()> {
        self.inner.get_stream_to(key, dest).await
    }
}

/// Opt-in per-`Collection` cache of the decrypted, deserialized value,
/// instead of [`CachedBackend`]'s raw bytes -- trades away reusability
/// across other types/collections that might share the same S3 key (rare in
/// practice: `Collection`/`SecondaryIndex` use distinct key namespaces by
/// design) for skipping AEAD-open + deserialize on every hit, which matters
/// when the priority is read latency and the collection is read far more
/// than it's written.
///
/// It never talks to a `Backend` itself, so keeping it consistent takes the
/// caller's help on both sides:
///
/// - A miss is filled through [`Self::begin_read`], called *before* reading
///   the backend, so that a value replaced meanwhile isn't cached.
/// - A write or delete calls [`Self::invalidate`] once the backend answered,
///   whatever the answer was.
pub struct TypedCache<T> {
    config: CacheConfig,
    /// The value is wrapped in `Arc` so a hit is a refcount bump rather than
    /// a copy of the whole struct -- for a value with several text fields,
    /// that's the difference this cache exists to capture.
    index: Mutex<Index<Arc<T>>>,
}

impl<T> std::fmt::Debug for TypedCache<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TypedCache").field("config", &self.config).finish()
    }
}

impl<T> TypedCache<T> {
    pub fn new(config: CacheConfig) -> Self {
        let index = Mutex::new(Index::new(&config));
        TypedCache { config, index }
    }

    /// A fresh cache hit for `name`, or `None` on a miss/expired entry --
    /// the caller still has to fall back to [`Self::begin_read`] and a real
    /// `get` on `None`.
    pub fn get(&self, name: &str) -> Option<(Arc<T>, Option<String>)> {
        with_index(&self.index, |index| index.lookup(name))
    }

    /// Announces a read of `name` from the backend. Call it before the read
    /// starts, and hand the result to [`TypedRead::insert`].
    pub fn begin_read<'a>(&'a self, name: &'a str) -> TypedRead<'a, T> {
        TypedRead {
            cache: self,
            name,
            ticket: lock(&self.index).begin_read(name),
        }
    }

    /// Caches `value` unconditionally, over any read still in flight.
    ///
    /// Only for a value known to be current. One that was *read* may have been
    /// replaced since, and nothing here can tell: use [`Self::begin_read`].
    pub fn insert(&self, name: &str, value: Arc<T>, etag: Option<String>) {
        with_index(&self.index, |index| {
            index.invalidate(name);
            let ticket = index.begin_read(name);
            index.insert(name, &ticket, value, 0, etag, None);
        });
    }

    /// Same invalidation moment as `CachedBackend`'s: any write or delete
    /// through the owning `Collection` must drop the stale entry rather
    /// than risk serving it past its own TTL. Reads that began before this
    /// call are not cached either.
    pub fn invalidate(&self, name: &str) {
        with_index(&self.index, |index| index.invalidate(name));
    }
}

/// A read on its way from the backend to a [`TypedCache`], from
/// [`TypedCache::begin_read`]. Dropping it caches nothing.
#[must_use = "a read that is never inserted leaves the cache cold"]
pub struct TypedRead<'a, T> {
    cache: &'a TypedCache<T>,
    name: &'a str,
    ticket: ReadTicket,
}

impl<T> std::fmt::Debug for TypedRead<'_, T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TypedRead").field("name", &self.name).finish()
    }
}

impl<T> TypedRead<'_, T> {
    /// Caches what the read brought back, unless the name was invalidated or
    /// a later read was cached since it began: the value is then still right
    /// for the caller that asked, but not for the next one.
    pub fn insert(self, value: Arc<T>, etag: Option<String>) {
        with_index(&self.cache.index, |index| {
            index.insert(self.name, &self.ticket, value, 0, etag, None);
        });
    }
}
