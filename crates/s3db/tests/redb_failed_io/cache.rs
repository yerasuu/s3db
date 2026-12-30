//! A cache in a `redb` file: it may forget, but it goes on caching and never answers anything else
//! than what the store has.

use crate::shim::{EIO, ENOSPC, FOREVER, fail, failing_root, mend, run_failing};
use anyhow::Result;
use s3db::{
    Backend, CacheBacking, CacheConfig, CachedBackend, Cas, DeleteOutcome, LocalBackend, LocalEngine, LocalParams,
};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

const CACHE: &str = "/s3db-cache.redb";

#[derive(Debug)]
struct Counting {
    inner: LocalBackend,
    gets: AtomicUsize,
}

#[async_trait::async_trait]
impl Backend for Counting {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.gets.fetch_add(1, Ordering::SeqCst);
        self.inner.get(key).await
    }
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        self.inner.put_cas(key, body, expected_etag).await
    }
    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        self.inner.delete(key).await
    }
    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        self.inner.delete_many(keys).await
    }
    async fn delete_cas(&self, key: &str, expected_etag: &str) -> Result<Cas> {
        self.inner.delete_cas(key, expected_etag).await
    }
    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        self.inner.list_prefix(prefix).await
    }
    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.inner.get_range(key, offset, len).await
    }
}

async fn store(root: &Path) -> Arc<Counting> {
    let params = LocalParams::new(root.join("store").to_string_lossy().into_owned(), LocalEngine::Redb);
    let store = Counting {
        inner: LocalBackend::new(&params),
        gets: AtomicUsize::new(0),
    };
    for i in 0..KEYS {
        let put = store.put_cas(&key(i), body(i), None).await;
        assert_eq!(put.unwrap(), Cas::Ok);
    }
    Arc::new(store)
}

const KEYS: usize = 6;

fn key(i: usize) -> String {
    format!("k{i}")
}

fn body(i: usize) -> Vec<u8> {
    vec![i as u8; 60_000]
}

fn cached(root: &Path, store: &Arc<Counting>) -> CachedBackend {
    let config = CacheConfig::default()
        .with_ttl(Duration::from_secs(3600))
        .with_backing(CacheBacking::redb(root.join("cache")));
    CachedBackend::new(store.clone(), config)
}

async fn read_all(cached: &CachedBackend, case: &str) {
    for i in 0..KEYS {
        assert!(cached.get(&key(i)).await.unwrap().0 == body(i), "{case}: {i}");
    }
}

#[test]
fn it_caches_again_after_any_failure() {
    run_failing("cache::any_failure_child");
}

#[tokio::test]
#[ignore = "run by it_caches_again_after_any_failure"]
async fn any_failure_child() {
    let Some(root) = failing_root() else { return };
    let store = store(&root).await;
    for (kind, code) in [("write", ENOSPC), ("sync", EIO), ("resize", ENOSPC), ("read", EIO)] {
        for lasts in [1, FOREVER] {
            for from in 0..12 {
                let case = format!("{kind} {code} from {from} for {lasts}");
                let cached = cached(&root, &store);
                // Half of them are there when it fails.
                for i in 0..KEYS / 2 {
                    cached.get(&key(i)).await.unwrap();
                }
                fail(CACHE, kind, code, from, from.saturating_add(lasts));
                read_all(&cached, &case).await;
                read_all(&cached, &case).await;
                mend();
                read_all(&cached, &case).await;
                read_all(&cached, &case).await;
                let before = store.gets.load(Ordering::SeqCst);
                read_all(&cached, &case).await;
                assert_eq!(store.gets.load(Ordering::SeqCst), before, "{case}: it no longer caches");
            }
        }
    }
    // Only its own directories, which went with each.
    let left = std::fs::read_dir(root.join("cache")).unwrap();
    assert_eq!(left.filter(|entry| entry.as_ref().unwrap().path().is_dir()).count(), 0);
}

#[test]
fn it_never_waits_for_the_disk() {
    run_failing("cache::no_sync_child");
}

/// Nothing in the file outlives the process, so nothing has to be on disk.
#[tokio::test]
#[ignore = "run by it_never_waits_for_the_disk"]
async fn no_sync_child() {
    let Some(root) = failing_root() else { return };
    let store = store(&root).await;
    fail(CACHE, "sync", EIO, 0, FOREVER);
    let cached = cached(&root, &store);
    read_all(&cached, "first").await;
    let before = store.gets.load(Ordering::SeqCst);
    read_all(&cached, "second").await;
    assert_eq!(
        store.gets.load(Ordering::SeqCst),
        before,
        "a sync was asked for, and failed"
    );
}
