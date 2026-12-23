use anyhow::Result;
use futures::future::BoxFuture;
use s3db::atomic::BatchOp;
use s3db::{Backend, Cas, DeleteOutcome, LocalBackend, LocalEngine, LocalParams, RequestCache};
use std::path::Path;
use std::sync::Arc;
use tokio::sync::Semaphore;

/// Holds the reply of its first `get` back until released, by when the value
/// it carries may be outdated. Every other call goes straight to `redb`,
/// native transactions included.
#[derive(Debug)]
struct SlowFirstGet {
    inner: LocalBackend,
    first: Semaphore,
    read: Semaphore,
    release: Semaphore,
}

#[async_trait::async_trait]
impl Backend for SlowFirstGet {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    fn as_atomic(&self) -> Option<&dyn s3db::atomic::AtomicBackend> {
        self.inner.as_atomic()
    }
    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        let answer = self.inner.get(key).await;
        if let Ok(first) = self.first.try_acquire() {
            first.forget();
            self.read.add_permits(1);
            self.release.acquire().await?.forget();
        }
        answer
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
    #[cfg(feature = "streaming")]
    async fn put_stream(&self, key: &str, source: &Path) -> Result<()> {
        self.inner.put_stream(key, source).await
    }
    #[cfg(feature = "streaming")]
    async fn get_stream(&self, key: &str, dest: &Path) -> Result<()> {
        self.inner.get_stream(key, dest).await
    }
}

type Write = for<'a> fn(&'a RequestCache, &'a str, &'a Path) -> BoxFuture<'a, ()>;

/// Runs `write` while a read of the same key is in flight, and returns what
/// the cache answers once both are done.
async fn read_after(write: Write) -> Option<Vec<u8>> {
    let dir = tempfile::tempdir().unwrap();
    let slow = Arc::new(SlowFirstGet {
        inner: LocalBackend::new(&LocalParams {
            bucket: dir.path().join("bucket").to_string_lossy().into_owned(),
            engine: LocalEngine::Redb,
        }),
        first: Semaphore::new(1),
        read: Semaphore::new(0),
        release: Semaphore::new(0),
    });
    slow.put_cas("k", b"old".to_vec(), None).await.unwrap();
    let etag = slow.inner.get("k").await.unwrap().1.unwrap();
    let cache = Arc::new(RequestCache::new(slow.clone()));

    let reader = cache.clone();
    let reader = tokio::spawn(async move { reader.get("k").await.unwrap().0 });
    slow.read.acquire().await.unwrap().forget();
    write(&cache, &etag, dir.path()).await;
    slow.release.add_permits(1);
    assert_eq!(reader.await.unwrap(), b"old");

    let (body, etag) = cache.get("k").await.unwrap();
    etag.map(|_| body)
}

#[tokio::test]
async fn a_read_overtaken_by_a_write_is_not_remembered() {
    let new = Some(b"new".to_vec());
    let after_put = read_after(|cache, etag, _| {
        Box::pin(async move {
            let cas = cache.put_cas("k", b"new".to_vec(), Some(etag)).await.unwrap();
            assert_eq!(cas, Cas::Ok);
        })
    });
    assert_eq!(after_put.await, new, "put_cas");

    let after_batch = read_after(|cache, etag, _| {
        Box::pin(async move {
            let put = BatchOp::Put {
                key: "k".into(),
                body: b"new".to_vec(),
                expected_etag: Some(etag.to_string()),
            };
            cache.as_atomic().unwrap().commit_batch(vec![put]).await.unwrap();
        })
    });
    assert_eq!(after_batch.await, new, "commit_batch");

    let after_delete = read_after(|cache, _, _| {
        Box::pin(async move {
            cache.delete("k").await.unwrap();
        })
    });
    assert_eq!(after_delete.await, None, "delete");

    let after_delete_many = read_after(|cache, _, _| {
        Box::pin(async move {
            cache.delete_many(&["k".to_string()]).await.unwrap();
        })
    });
    assert_eq!(after_delete_many.await, None, "delete_many");

    let after_delete_cas = read_after(|cache, etag, _| {
        Box::pin(async move {
            assert_eq!(cache.delete_cas("k", etag).await.unwrap(), Cas::Ok);
        })
    });
    assert_eq!(after_delete_cas.await, None, "delete_cas");
}

#[cfg(feature = "streaming")]
#[tokio::test]
async fn a_read_overtaken_by_an_upload_is_not_remembered() {
    let after_upload = read_after(|cache, _, dir| {
        Box::pin(async move {
            let source = dir.join("source");
            std::fs::write(&source, b"new").unwrap();
            cache.put_stream("k", &source).await.unwrap();
        })
    });
    assert_eq!(after_upload.await.as_deref(), Some(&b"new"[..]));
}
