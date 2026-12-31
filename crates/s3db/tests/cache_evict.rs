//! `Backend::evict`: how a write made around a cache is picked up before the
//! TTL runs out, through the stack `build_resilient_backend` composes.

use anyhow::Result;
use s3db::{
    Backend, Cas, DeleteOutcome, LocalBackend, LocalEngine, LocalParams, NoopMetrics, RequestCache, ResilienceConfig,
    build_resilient_backend,
};
#[cfg(feature = "streaming")]
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::sync::Semaphore;

/// A driver that isn't a `LocalBackend` to the stack, so every layer is built,
/// and that can hold a read back after the store has answered it.
#[derive(Debug)]
struct Remote {
    store: LocalBackend,
    hold_next_get: AtomicBool,
    held: Semaphore,
    release: Semaphore,
}

impl Remote {
    fn new(root: PathBuf) -> Arc<Remote> {
        Arc::new(Remote {
            store: LocalBackend::new(&LocalParams::new(
                root.to_string_lossy().into_owned(),
                LocalEngine::Redb,
            )),
            hold_next_get: AtomicBool::new(false),
            held: Semaphore::new(0),
            release: Semaphore::new(0),
        })
    }

    async fn write_elsewhere(&self, key: &str, body: &[u8]) {
        let (_, etag) = self.store.get(key).await.unwrap();
        let cas = self.store.put_cas(key, body.to_vec(), etag.as_deref()).await;
        assert_eq!(cas.unwrap(), Cas::Ok);
    }
}

#[async_trait::async_trait]
impl Backend for Remote {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        let answer = self.store.get(key).await;
        if self.hold_next_get.swap(false, Ordering::SeqCst) {
            self.held.add_permits(1);
            self.release.acquire().await.unwrap().forget();
        }
        answer
    }
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        self.store.put_cas(key, body, expected_etag).await
    }
    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        self.store.delete(key).await
    }
    async fn delete_cas(&self, key: &str, etag: &str) -> Result<Cas> {
        self.store.delete_cas(key, etag).await
    }
    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        self.store.delete_many(keys).await
    }
    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        self.store.list_prefix(prefix).await
    }
    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.store.get_range(key, offset, len).await
    }
    #[cfg(feature = "streaming")]
    async fn put_stream(&self, key: &str, source: &Path) -> Result<()> {
        self.store.put_stream(key, source).await
    }
    #[cfg(feature = "streaming")]
    async fn get_stream(&self, key: &str, dest: &Path) -> Result<()> {
        self.store.get_stream(key, dest).await
    }
}

/// The composed stack under a request cache, as a server holds it.
fn stack(remote: &Arc<Remote>, local_dir: PathBuf) -> Arc<dyn Backend> {
    let mut config = {
        let mut built = ResilienceConfig::default();
        built.local_dir = local_dir;
        built
    };
    config.cache.ttl = Duration::from_secs(3600);
    let shared = build_resilient_backend(remote.clone(), config, Arc::new(NoopMetrics)).backend;
    Arc::new(RequestCache::new(shared))
}

async fn body(backend: &dyn Backend, key: &str) -> Vec<u8> {
    backend.get(key).await.unwrap().0
}

#[tokio::test]
async fn an_evicted_key_is_read_from_the_driver_again() {
    let dir = tempfile::tempdir().unwrap();
    let remote = Remote::new(dir.path().join("store"));
    let request = stack(&remote, dir.path().join("local"));
    remote.write_elsewhere("refs", b"v1").await;
    remote.write_elsewhere("other", b"v1").await;
    assert_eq!(body(request.as_ref(), "refs").await, b"v1");
    assert_eq!(body(request.as_ref(), "other").await, b"v1");

    remote.write_elsewhere("refs", b"v2").await;
    remote.write_elsewhere("other", b"v2").await;
    assert_eq!(body(request.as_ref(), "refs").await, b"v1", "cached");

    request.evict("refs");
    assert_eq!(body(request.as_ref(), "refs").await, b"v2");
    assert_eq!(body(request.as_ref(), "other").await, b"v1", "only the evicted key");
}

/// A read that left before the eviction comes back after it, with the old
/// bytes: they answer that caller and must not fill any cache.
#[tokio::test]
async fn a_read_in_flight_when_a_key_is_evicted_is_not_cached() {
    let dir = tempfile::tempdir().unwrap();
    let remote = Remote::new(dir.path().join("store"));
    let request = stack(&remote, dir.path().join("local"));
    remote.write_elsewhere("refs", b"v1").await;

    remote.hold_next_get.store(true, Ordering::SeqCst);
    let slow = tokio::spawn({
        let request = Arc::clone(&request);
        async move { body(request.as_ref(), "refs").await }
    });
    remote.held.acquire().await.unwrap().forget();
    remote.write_elsewhere("refs", b"v2").await;
    request.evict("refs");
    remote.release.add_permits(1);
    assert_eq!(slow.await.unwrap(), b"v1");

    assert_eq!(body(request.as_ref(), "refs").await, b"v2");
}

/// A cache bounded only by entries could take gigabytes of large objects.
#[test]
fn the_default_cache_is_bounded_in_bytes() {
    assert_eq!(s3db::CacheConfig::default().max_bytes, Some(256 * 1024 * 1024));
}
