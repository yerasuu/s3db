use super::LocalBackend;
use super::common;
use anyhow::Result;
use s3db::backend::{Backend, Cas, DeleteOutcome};
use s3db::request_cache::*;
#[cfg(any(test, feature = "streaming"))]
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

/// Test-only decorator counting how many times `get` actually reaches
/// the inner backend — the thing `RequestCache` is supposed to shield
/// its inner backend from on a repeat read of the same key.
#[derive(Debug)]
struct CountingBackend {
    inner: LocalBackend,
    gets: AtomicUsize,
}

impl CountingBackend {
    fn new(inner: LocalBackend) -> Self {
        CountingBackend {
            inner,
            gets: AtomicUsize::new(0),
        }
    }

    fn get_count(&self) -> usize {
        self.gets.load(Ordering::SeqCst)
    }
}

#[async_trait::async_trait]
impl Backend for CountingBackend {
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

    async fn delete_cas(&self, key: &str, etag: &str) -> Result<Cas> {
        self.inner.delete_cas(key, etag).await
    }

    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        self.inner.delete_many(keys).await
    }

    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        self.inner.list_prefix(prefix).await
    }

    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.inner.get_range(key, offset, len).await
    }

    #[cfg(feature = "streaming")]
    async fn put_stream(&self, key: &str, source: &Path) -> Result<()> {
        self.inner.put_stream(key, source).await
    }

    #[cfg(feature = "streaming")]
    async fn get_stream(&self, key: &str, dest: &Path) -> Result<()> {
        self.inner.get_stream(key, dest).await
    }
}

fn local_backend(root: &Path) -> LocalBackend {
    common::files_backend(root)
}

#[tokio::test]
async fn a_second_get_on_the_same_key_is_served_from_the_cache() {
    let dir = tempfile::tempdir().unwrap();
    let counting = Arc::new(CountingBackend::new(local_backend(dir.path())));
    assert_eq!(counting.put_cas("k", b"v1".to_vec(), None).await.unwrap(), Cas::Ok);

    let cache = RequestCache::new(Arc::clone(&counting) as Arc<dyn Backend>);
    let (bytes1, _) = cache.get("k").await.unwrap();
    let (bytes2, _) = cache.get("k").await.unwrap();

    assert_eq!(bytes1, b"v1");
    assert_eq!(bytes2, b"v1");
    assert_eq!(counting.get_count(), 1);
}

#[tokio::test]
async fn put_cas_invalidates_so_the_next_get_is_real_and_fresh() {
    let dir = tempfile::tempdir().unwrap();
    let counting = Arc::new(CountingBackend::new(local_backend(dir.path())));
    assert_eq!(counting.put_cas("k", b"v1".to_vec(), None).await.unwrap(), Cas::Ok);

    let cache = RequestCache::new(Arc::clone(&counting) as Arc<dyn Backend>);
    let (_, etag1) = cache.get("k").await.unwrap();
    assert_eq!(counting.get_count(), 1);

    // Write through the cache itself, as a real caller would.
    assert_eq!(
        cache.put_cas("k", b"v2".to_vec(), etag1.as_deref()).await.unwrap(),
        Cas::Ok
    );

    let (bytes2, _) = cache.get("k").await.unwrap();
    assert_eq!(bytes2, b"v2");
    // The get after the write must have gone to the inner backend again,
    // not returned the stale cached "v1".
    assert_eq!(counting.get_count(), 2);
}

#[tokio::test]
async fn delete_invalidates_so_the_next_get_sees_the_key_is_gone() {
    let dir = tempfile::tempdir().unwrap();
    let counting = Arc::new(CountingBackend::new(local_backend(dir.path())));
    assert_eq!(counting.put_cas("k", b"v1".to_vec(), None).await.unwrap(), Cas::Ok);

    let cache = RequestCache::new(Arc::clone(&counting) as Arc<dyn Backend>);
    let (bytes1, _) = cache.get("k").await.unwrap();
    assert_eq!(bytes1, b"v1");
    assert_eq!(counting.get_count(), 1);

    cache.delete("k").await.unwrap().ensure_complete().unwrap();

    let (bytes2, etag2) = cache.get("k").await.unwrap();
    assert!(bytes2.is_empty());
    assert!(etag2.is_none());
    assert_eq!(counting.get_count(), 2);
}

#[tokio::test]
async fn delete_many_invalidates_every_key_it_touches() {
    let dir = tempfile::tempdir().unwrap();
    let counting = Arc::new(CountingBackend::new(local_backend(dir.path())));
    assert_eq!(counting.put_cas("a", b"v1".to_vec(), None).await.unwrap(), Cas::Ok);
    assert_eq!(counting.put_cas("b", b"v1".to_vec(), None).await.unwrap(), Cas::Ok);

    let cache = RequestCache::new(Arc::clone(&counting) as Arc<dyn Backend>);
    cache.get("a").await.unwrap();
    cache.get("b").await.unwrap();
    assert_eq!(counting.get_count(), 2);

    cache
        .delete_many(&["a".to_string(), "b".to_string()])
        .await
        .unwrap()
        .ensure_complete()
        .unwrap();

    cache.get("a").await.unwrap();
    cache.get("b").await.unwrap();
    assert_eq!(counting.get_count(), 4);
}
