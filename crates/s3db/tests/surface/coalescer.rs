use super::common;
use anyhow::Result;
use s3db::backend::{Backend, Cas};
use s3db::coalescer::*;
use std::sync::Arc;
use std::time::Duration;

fn backend(root: &std::path::Path) -> Arc<dyn Backend> {
    Arc::new(common::files_backend(root))
}

/// Counts the requests reaching storage.
#[derive(Debug)]
struct Counting {
    inner: Arc<dyn Backend>,
    gets: std::sync::atomic::AtomicUsize,
    puts: std::sync::atomic::AtomicUsize,
}

#[async_trait::async_trait]
impl Backend for Counting {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.gets.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.inner.get(key).await
    }
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        self.puts.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.inner.put_cas(key, body, expected_etag).await
    }
    async fn delete(&self, key: &str) -> Result<s3db::backend::DeleteOutcome> {
        self.inner.delete(key).await
    }
    async fn delete_cas(&self, key: &str, etag: &str) -> Result<s3db::backend::Cas> {
        self.inner.delete_cas(key, etag).await
    }
    async fn delete_many(&self, keys: &[String]) -> Result<s3db::backend::DeleteOutcome> {
        self.inner.delete_many(keys).await
    }
    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        self.inner.list_prefix(prefix).await
    }
    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.inner.get_range(key, offset, len).await
    }
    #[cfg(feature = "streaming")]
    async fn put_stream(&self, key: &str, source: &std::path::Path) -> Result<()> {
        self.inner.put_stream(key, source).await
    }
    #[cfg(feature = "streaming")]
    async fn get_stream(&self, key: &str, dest: &std::path::Path) -> Result<()> {
        self.inner.get_stream(key, dest).await
    }
}

#[tokio::test(start_paused = true)]
async fn confirmed_writes_within_a_window_take_one_put_and_are_all_answered() {
    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(Counting {
        inner: backend(dir.path()),
        gets: Default::default(),
        puts: Default::default(),
    });
    let coalescer = WriteCoalescer::new(storage.clone(), Duration::from_millis(20));
    let calls = (0..10u8).map(|n| coalescer.write_confirmed("k".to_string(), vec![n]));
    let outcomes = futures::future::join_all(calls).await;

    assert!(outcomes.into_iter().all(|outcome| outcome.unwrap() == Cas::Ok));
    assert_eq!(storage.gets.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(storage.puts.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(storage.inner.get("k").await.unwrap().0, [9]);
}
