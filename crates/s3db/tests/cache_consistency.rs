//! What `CachedBackend` may serve after this process, or another one, has
//! written: every backing, through the public surface.

use anyhow::Result;
use s3db::atomic::{AtomicBackend, BatchOp, BatchOutcome};
use s3db::{
    Backend, CacheBacking, CacheConfig, CachedBackend, Cas, DeleteOutcome, LocalBackend, LocalEngine, LocalParams,
    TypedCache,
};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::Semaphore;

/// The driver under the cache. Counts reads, and can hold a read or a write
/// back *after* the store has performed it, as a slow response does.
#[derive(Debug)]
struct Driver {
    store: LocalBackend,
    gets: AtomicUsize,
    hold_next_get: AtomicBool,
    hold_next_put: AtomicBool,
    lose_next_write: AtomicBool,
    held: Semaphore,
    release: Semaphore,
}

impl Driver {
    fn new(root: &Path) -> Arc<Driver> {
        Arc::new(Driver {
            store: LocalBackend::new(&LocalParams::new(
                root.join("store").to_string_lossy().into_owned(),
                LocalEngine::Redb,
            )),
            gets: AtomicUsize::new(0),
            hold_next_get: AtomicBool::new(false),
            hold_next_put: AtomicBool::new(false),
            lose_next_write: AtomicBool::new(false),
            held: Semaphore::new(0),
            release: Semaphore::new(0),
        })
    }

    async fn hold_if(&self, flag: &AtomicBool) {
        if flag.swap(false, Ordering::SeqCst) {
            self.held.add_permits(1);
            self.release.acquire().await.unwrap().forget();
        }
    }

    /// A write this process's cache can't know about.
    async fn write_elsewhere(&self, key: &str, body: &[u8]) {
        let (_, etag) = self.store.get(key).await.unwrap();
        let cas = self.store.put_cas(key, body.to_vec(), etag.as_deref()).await;
        assert_eq!(cas.unwrap(), Cas::Ok);
    }

    /// An error for a request that was sent: the store hasn't applied it, and
    /// may still do so.
    fn lose_if_told(&self) -> Result<()> {
        anyhow::ensure!(!self.lose_next_write.swap(false, Ordering::SeqCst), "reply lost");
        Ok(())
    }

    fn gets(&self) -> usize {
        self.gets.load(Ordering::SeqCst)
    }
}

#[async_trait::async_trait]
impl AtomicBackend for Driver {
    async fn commit_batch(&self, ops: Vec<BatchOp>) -> Result<BatchOutcome> {
        self.lose_if_told()?;
        let store = self.store.as_atomic().unwrap();
        store.commit_batch(ops).await
    }
}

#[async_trait::async_trait]
impl Backend for Driver {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.gets.fetch_add(1, Ordering::SeqCst);
        let answer = self.store.get(key).await;
        self.hold_if(&self.hold_next_get).await;
        answer
    }
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        self.lose_if_told()?;
        let answer = self.store.put_cas(key, body, expected_etag).await;
        self.hold_if(&self.hold_next_put).await;
        answer
    }
    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        self.lose_if_told()?;
        self.store.delete(key).await
    }
    /// A lost batch delete is reported the way S3 does it for single keys:
    /// an `Ok` that confirms nothing.
    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        if self.lose_next_write.swap(false, Ordering::SeqCst) {
            return Ok(DeleteOutcome::new(keys.len(), 0));
        }
        self.store.delete_many(keys).await
    }
    async fn delete_cas(&self, key: &str, expected_etag: &str) -> Result<Cas> {
        self.lose_if_told()?;
        self.store.delete_cas(key, expected_etag).await
    }
    fn as_atomic(&self) -> Option<&dyn AtomicBackend> {
        Some(self)
    }
    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        self.store.list_prefix(prefix).await
    }
    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.store.get_range(key, offset, len).await
    }
    #[cfg(feature = "streaming")]
    async fn put_stream(&self, key: &str, source: &Path) -> Result<()> {
        self.lose_if_told()?;
        self.store.put_stream(key, source).await
    }
    #[cfg(feature = "streaming")]
    async fn get_stream(&self, key: &str, dest: &Path) -> Result<()> {
        self.store.get_stream(key, dest).await
    }
}

fn cache(driver: &Arc<Driver>, backing: CacheBacking) -> Arc<CachedBackend> {
    Arc::new(CachedBackend::new(Arc::clone(driver) as Arc<dyn Backend>, {
        let mut built = CacheConfig::default();
        built.ttl = Duration::from_secs(3600);
        built.backing = backing;
        built
    }))
}

fn backings(root: &Path) -> [CacheBacking; 3] {
    [
        CacheBacking::Memory,
        CacheBacking::disk(root.join("disk-cache")),
        CacheBacking::redb(root.join("redb-cache")),
    ]
}

async fn body(backend: &dyn Backend, key: &str) -> Vec<u8> {
    backend.get(key).await.unwrap().0
}

#[cfg(feature = "streaming")]
#[tokio::test]
async fn a_streamed_write_drops_the_cached_object() {
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("source");
    std::fs::write(&source, b"streamed").unwrap();
    for backing in backings(dir.path()) {
        let driver = Driver::new(&dir.path().join(format!("{backing:?}").replace('/', "_")));
        let cached = cache(&driver, backing.clone());
        assert_eq!(cached.put_cas("k", b"old".to_vec(), None).await.unwrap(), Cas::Ok);
        assert_eq!(body(cached.as_ref(), "k").await, b"old", "{backing:?}");

        cached.put_stream("k", &source).await.unwrap();
        assert_eq!(body(cached.as_ref(), "k").await, b"streamed", "{backing:?}");
    }
}

/// A read takes v1 from the driver and is slow to come back; v2 is written
/// and cached meanwhile. The late v1 must not replace it.
#[tokio::test]
async fn a_read_overtaken_by_a_write_is_not_cached() {
    let root = tempfile::tempdir().unwrap();
    for (n, backing) in backings(root.path()).into_iter().enumerate() {
        let driver = Driver::new(&root.path().join(n.to_string()));
        driver.write_elsewhere("k", b"v1").await;
        let (_, v1_etag) = driver.store.get("k").await.unwrap();
        let cached = cache(&driver, backing.clone());

        driver.hold_next_get.store(true, Ordering::SeqCst);
        let slow = tokio::spawn({
            let cached = Arc::clone(&cached);
            async move { body(cached.as_ref(), "k").await }
        });
        driver.held.acquire().await.unwrap().forget();
        let cas = cached.put_cas("k", b"v2".to_vec(), v1_etag.as_deref()).await;
        assert_eq!(cas.unwrap(), Cas::Ok);
        driver.release.add_permits(1);
        assert_eq!(slow.await.unwrap(), b"v1", "{backing:?}");

        assert_eq!(body(cached.as_ref(), "k").await, b"v2", "{backing:?}");
    }
}

/// The caller gives up on a write the driver has already applied.
#[tokio::test]
async fn a_cancelled_write_still_drops_the_cached_object() {
    let root = tempfile::tempdir().unwrap();
    for (n, backing) in backings(root.path()).into_iter().enumerate() {
        let driver = Driver::new(&root.path().join(n.to_string()));
        driver.write_elsewhere("k", b"v1").await;
        let cached = cache(&driver, backing.clone());
        let (_, etag) = cached.get("k").await.unwrap();

        driver.hold_next_put.store(true, Ordering::SeqCst);
        let write = tokio::spawn({
            let cached = Arc::clone(&cached);
            async move { cached.put_cas("k", b"v2".to_vec(), etag.as_deref()).await }
        });
        driver.held.acquire().await.unwrap().forget();
        write.abort();
        assert!(write.await.unwrap_err().is_cancelled());

        assert_eq!(body(cached.as_ref(), "k").await, b"v2", "{backing:?}");
    }
}

#[derive(Clone, Copy, Debug)]
enum Write {
    PutCas,
    Delete,
    DeleteMany,
    DeleteCas,
    Batch,
    #[cfg(feature = "streaming")]
    Stream,
}

const WRITES: &[Write] = &[
    Write::PutCas,
    Write::Delete,
    Write::DeleteMany,
    Write::DeleteCas,
    Write::Batch,
    #[cfg(feature = "streaming")]
    Write::Stream,
];

impl Write {
    /// Writes `k` through `backend`, returning whether all of it was confirmed.
    // Only the streaming write reads `source`.
    #[cfg_attr(not(feature = "streaming"), allow(unused_variables))]
    async fn send(self, backend: &dyn Backend, etag: &str, source: &Path) -> bool {
        match self {
            Write::PutCas => backend.put_cas("k", b"v2".to_vec(), Some(etag)).await.is_ok(),
            Write::Delete => backend.delete("k").await.is_ok(),
            Write::DeleteMany => {
                let outcome = backend.delete_many(&["k".to_string()]).await.unwrap();
                outcome.confirmed == outcome.attempted
            }
            Write::DeleteCas => backend.delete_cas("k", etag).await.is_ok(),
            Write::Batch => {
                let put = BatchOp::put("k".into(), b"v2".to_vec(), Some(etag.to_string()));
                backend.as_atomic().unwrap().commit_batch(vec![put]).await.is_ok()
            }
            #[cfg(feature = "streaming")]
            Write::Stream => backend.put_stream("k", source).await.is_ok(),
        }
    }

    /// Applies to the store what [`Self::send`] asked for, and returns what
    /// `k` then holds.
    async fn land(self, driver: &Driver) -> Option<&'static [u8]> {
        match self {
            Write::Delete | Write::DeleteMany | Write::DeleteCas => {
                driver.store.delete("k").await.unwrap().ensure_complete().unwrap();
                None
            }
            _ => {
                driver.write_elsewhere("k", b"v2").await;
                Some(b"v2")
            }
        }
    }
}

/// An error doesn't say the write won't happen: what is read before it lands
/// must not be kept.
#[tokio::test]
async fn a_failed_write_that_lands_later_leaves_no_old_value_behind() {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("source");
    std::fs::write(&source, b"v2").unwrap();
    for (n, backing) in backings(root.path()).into_iter().enumerate() {
        for &write in WRITES {
            let driver = Driver::new(&root.path().join(format!("{n}-{write:?}")));
            driver.write_elsewhere("k", b"v1").await;
            let cached = cache(&driver, backing.clone());
            let (_, etag) = cached.get("k").await.unwrap();

            driver.lose_next_write.store(true, Ordering::SeqCst);
            let confirmed = write.send(cached.as_ref(), &etag.unwrap(), &source).await;
            assert!(!confirmed, "{write:?}");
            assert_eq!(body(cached.as_ref(), "k").await, b"v1", "{write:?} {backing:?}");

            let expected = write.land(&driver).await;
            let (body, etag) = cached.get("k").await.unwrap();
            assert_eq!(etag.map(|_| body).as_deref(), expected, "{write:?} {backing:?}");
        }
    }
}

/// Keeping a key out of the cache after a failed write lasts one TTL, not for
/// the cache's whole life; an answered conflict doesn't start it at all.
#[tokio::test]
async fn a_failed_write_keeps_its_key_uncached_for_one_ttl() {
    let root = tempfile::tempdir().unwrap();
    let driver = Driver::new(root.path());
    driver.write_elsewhere("k", b"v1").await;
    let ttl = Duration::from_millis(500);
    let cached = CachedBackend::new(Arc::clone(&driver) as Arc<dyn Backend>, {
        let mut built = CacheConfig::default();
        built.ttl = ttl;
        built
    });
    let driver_reads = async || {
        let before = driver.gets();
        cached.get("k").await.unwrap();
        cached.get("k").await.unwrap();
        driver.gets() - before
    };

    let conflict = cached.put_cas("k", b"v2".to_vec(), Some("stale")).await.unwrap();
    assert_eq!(conflict, Cas::Conflict);
    assert_eq!(driver_reads().await, 1, "cached after a conflict");

    driver.lose_next_write.store(true, Ordering::SeqCst);
    cached.delete("k").await.unwrap_err();
    assert_eq!(driver_reads().await, 2, "uncached after a failed write");

    tokio::time::sleep(ttl).await;
    assert_eq!(driver_reads().await, 1, "cached again");
}

/// Replacing an entry must dispose of the old bytes, not of the ones it has
/// just stored under the same key.
#[tokio::test]
async fn a_refreshed_object_is_still_cached() {
    let root = tempfile::tempdir().unwrap();
    for (n, backing) in backings(root.path()).into_iter().enumerate() {
        let driver = Driver::new(&root.path().join(n.to_string()));
        let cached = cache(&driver, backing.clone());
        assert_eq!(cached.put_cas("k", b"v1".to_vec(), None).await.unwrap(), Cas::Ok);
        let (_, etag) = cached.get("k").await.unwrap();
        assert_eq!(
            cached.put_cas("k", b"v2".to_vec(), etag.as_deref()).await.unwrap(),
            Cas::Ok
        );

        let before = driver.gets();
        assert_eq!(body(cached.as_ref(), "k").await, b"v2", "{backing:?}");
        assert_eq!(driver.gets(), before, "{backing:?}: must be a hit");
    }
}

/// Two processes given the same directory: starting the second must not take
/// the first one's bytes away, and neither may serve the other's bytes under
/// its own etag -- a compare-and-swap built on such a pair loses an update.
#[tokio::test]
async fn caches_sharing_a_directory_keep_their_objects_apart() {
    let root = tempfile::tempdir().unwrap();
    for (n, backing) in backings(root.path()).into_iter().enumerate() {
        let driver = Driver::new(&root.path().join(n.to_string()));
        driver.write_elsewhere("k", b"v1").await;
        let v1 = driver.store.get("k").await.unwrap();
        let first = cache(&driver, backing.clone());
        assert_eq!(first.get("k").await.unwrap(), v1);

        driver.write_elsewhere("k", b"v2").await;
        let v2 = driver.store.get("k").await.unwrap();
        let second = cache(&driver, backing.clone());
        assert_eq!(second.get("k").await.unwrap(), v2, "{backing:?}");

        let before = driver.gets();
        assert_eq!(first.get("k").await.unwrap(), v1, "{backing:?}");
        assert_eq!(second.get("k").await.unwrap(), v2, "{backing:?}");
        assert_eq!(driver.gets(), before, "{backing:?}: both must be hits");
    }
}

#[tokio::test]
async fn starting_a_cache_leaves_other_files_in_its_directory_alone() {
    let root = tempfile::tempdir().unwrap();
    let driver = Driver::new(root.path());
    for backing in backings(root.path()) {
        let (CacheBacking::Disk { dir, .. } | CacheBacking::Redb { dir, .. }) = &backing else {
            continue;
        };
        std::fs::create_dir_all(dir.join("photos")).unwrap();
        std::fs::write(dir.join("photos/cat.jpg"), b"meow").unwrap();
        drop(cache(&driver, backing.clone()));
        assert_eq!(
            std::fs::read(dir.join("photos/cat.jpg")).unwrap(),
            b"meow",
            "{backing:?}"
        );
    }
}

fn subdirectories(dir: &Path) -> Vec<PathBuf> {
    let entries = std::fs::read_dir(dir).unwrap().map(|entry| entry.unwrap().path());
    entries.filter(|path| path.is_dir()).collect()
}

/// A killed process can't clean up after itself, so the next start does --
/// without touching the caches of processes still running.
#[tokio::test]
async fn an_abandoned_cache_is_removed_by_the_next_start() {
    let root = tempfile::tempdir().unwrap();
    for (n, backing) in backings(root.path()).into_iter().enumerate() {
        let (CacheBacking::Disk { dir, .. } | CacheBacking::Redb { dir, .. }) = &backing else {
            continue;
        };
        let driver = Driver::new(&root.path().join(n.to_string()));
        driver.write_elsewhere("k", b"v1").await;
        let running = cache(&driver, backing.clone());
        running.get("k").await.unwrap();

        // What a kill leaves: the same files, with nobody holding their lock.
        let live = subdirectories(dir).pop().unwrap();
        let mut abandoned = live.clone().into_os_string();
        abandoned.push("-killed");
        let abandoned = PathBuf::from(abandoned);
        std::fs::create_dir(&abandoned).unwrap();
        for file in std::fs::read_dir(&live).unwrap() {
            let file = file.unwrap();
            std::fs::copy(file.path(), abandoned.join(file.file_name())).unwrap();
        }

        let started = cache(&driver, backing.clone());
        assert!(!abandoned.exists(), "{backing:?}");
        assert!(live.exists(), "{backing:?}");
        let before = driver.gets();
        assert_eq!(body(running.as_ref(), "k").await, b"v1");
        assert_eq!(driver.gets(), before, "{backing:?}: must be a hit");

        drop((running, started));
        assert!(subdirectories(dir).is_empty(), "{backing:?}: {:?}", subdirectories(dir));
    }
}

fn typed_cache() -> TypedCache<&'static str> {
    TypedCache::new({
        let mut built = CacheConfig::default();
        built.ttl = Duration::from_secs(3600);
        built
    })
}

fn typed(cache: &TypedCache<&'static str>) -> Option<&'static str> {
    cache.get("k").map(|(value, _)| *value)
}

#[test]
fn a_typed_read_overtaken_by_a_write_is_not_cached() {
    let cache = typed_cache();
    let slow = cache.begin_read("k");
    cache.invalidate("k");
    slow.insert(Arc::new("v1"), Some("1".into()));
    assert_eq!(typed(&cache), None);

    // The same with the new value already read back and cached.
    let slow = cache.begin_read("k");
    cache.invalidate("k");
    cache.begin_read("k").insert(Arc::new("v2"), Some("2".into()));
    slow.insert(Arc::new("v1"), Some("1".into()));
    assert_eq!(typed(&cache), Some("v2"));
}

/// Nobody invalidates for a write made by another process, but the order the
/// reads began in still tells which value is newer.
#[test]
fn a_typed_read_does_not_replace_the_result_of_a_later_one() {
    let cache = typed_cache();
    let slow = cache.begin_read("k");
    std::thread::sleep(Duration::from_millis(1));
    cache.begin_read("k").insert(Arc::new("v2"), None);
    slow.insert(Arc::new("v1"), None);
    assert_eq!(typed(&cache), Some("v2"));
}

fn bounded_cache(driver: &Arc<Driver>, backing: CacheBacking, max_bytes: usize) -> Arc<CachedBackend> {
    Arc::new(CachedBackend::new(Arc::clone(driver) as Arc<dyn Backend>, {
        let mut built = CacheConfig::default();
        built.ttl = Duration::from_secs(3600);
        built.max_bytes = Some(max_bytes);
        built.backing = backing;
        built
    }))
}

#[tokio::test]
async fn an_object_over_max_bytes_leaves_the_other_entries_cached() {
    let root = tempfile::tempdir().unwrap();
    for (n, backing) in backings(root.path()).into_iter().enumerate() {
        let driver = Driver::new(&root.path().join(n.to_string()));
        driver.write_elsewhere("small", &[1; 40]).await;
        driver.write_elsewhere("big", &[2; 101]).await;
        let cached = bounded_cache(&driver, backing.clone(), 100);

        body(cached.as_ref(), "small").await;
        assert_eq!(body(cached.as_ref(), "big").await, [2; 101], "{backing:?}");
        let before = driver.gets();
        assert_eq!(body(cached.as_ref(), "small").await, [1; 40], "{backing:?}");
        assert_eq!(driver.gets(), before, "evicted by the oversize object, {backing:?}");

        body(cached.as_ref(), "big").await;
        assert_eq!(driver.gets(), before + 1, "oversize object cached, {backing:?}");
    }
}

#[tokio::test]
async fn max_bytes_bounds_what_stays_cached() {
    let root = tempfile::tempdir().unwrap();
    for (n, backing) in backings(root.path()).into_iter().enumerate() {
        let driver = Driver::new(&root.path().join(n.to_string()));
        for key in ["a", "b", "c"] {
            driver.write_elsewhere(key, &[0; 40]).await;
        }
        let cached = bounded_cache(&driver, backing.clone(), 80);
        let driver_reads = async |key: &str| {
            let before = driver.gets();
            body(cached.as_ref(), key).await;
            driver.gets() - before
        };

        // Two fill the limit exactly; the third pushes out the oldest.
        for key in ["a", "b"] {
            assert_eq!(driver_reads(key).await, 1, "{backing:?}");
        }
        for key in ["a", "b"] {
            assert_eq!(driver_reads(key).await, 0, "{key} {backing:?}");
        }
        assert_eq!(driver_reads("c").await, 1, "{backing:?}");
        assert_eq!(driver_reads("b").await, 0, "{backing:?}");
        assert_eq!(driver_reads("a").await, 1, "over the limit, {backing:?}");
    }
}

/// Not caching the new value must not leave the old one to be served, whether
/// it is already cached or still on its way from a slow read.
#[tokio::test]
async fn an_oversize_object_leaves_no_older_value_behind() {
    let root = tempfile::tempdir().unwrap();
    for (n, backing) in backings(root.path()).into_iter().enumerate() {
        for slow_read in [false, true] {
            let driver = Driver::new(&root.path().join(format!("{n}-{slow_read}")));
            driver.write_elsewhere("k", b"v1").await;
            let cached = bounded_cache(&driver, backing.clone(), 100);

            let slow = if slow_read {
                driver.hold_next_get.store(true, Ordering::SeqCst);
                let cached = Arc::clone(&cached);
                let slow = tokio::spawn(async move { body(cached.as_ref(), "k").await });
                driver.held.acquire().await.unwrap().forget();
                Some(slow)
            } else {
                body(cached.as_ref(), "k").await;
                None
            };
            driver.write_elsewhere("k", &[2; 101]).await;
            assert_eq!(cached.get_uncached("k").await.unwrap().0, [2; 101], "{backing:?}");
            if let Some(slow) = slow {
                driver.release.add_permits(1);
                assert_eq!(slow.await.unwrap(), b"v1", "{backing:?}");
            }

            assert_eq!(body(cached.as_ref(), "k").await, [2; 101], "{slow_read} {backing:?}");
        }
    }
}

/// The new engine reads its SSTables by range only, which the cache passes through, so reading
/// one back after its upload would cost a download of up to 64 MiB that nothing is served from.
/// Every other key, the SSTables of the old engine included, is still read back.
#[tokio::test]
async fn an_uploaded_sstable_of_the_new_engine_is_not_read_back() {
    const SST: &str = "app/main/sst/00000000000000000007-0123456789abcdef0123456789abcdef.sst";
    let others = [
        "table/sst/1760000000000-0123456789abcdef.sst",
        "app/main/sst/00000000000000000007-0123456789abcdef0123456789abcdef.json",
        "app/main/log/0000000000000000/0007",
    ];
    let root = tempfile::tempdir().unwrap();
    for (n, backing) in backings(root.path()).into_iter().enumerate() {
        let driver = Driver::new(&root.path().join(n.to_string()));
        let cached = cache(&driver, backing.clone());

        assert_eq!(cached.put_cas(SST, b"rows".to_vec(), None).await.unwrap(), Cas::Ok);
        assert_eq!(driver.gets(), 0, "{backing:?}");

        for key in others {
            let before = driver.gets();
            assert_eq!(cached.put_cas(key, b"body".to_vec(), None).await.unwrap(), Cas::Ok);
            assert_eq!(body(cached.as_ref(), key).await, b"body", "{key} {backing:?}");
            assert_eq!(driver.gets(), before + 1, "{key} {backing:?}");
        }
    }
}
