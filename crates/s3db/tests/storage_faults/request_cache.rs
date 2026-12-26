use anyhow::Result;
use futures::future::BoxFuture;
use s3db::atomic::{AtomicBackend, BatchOp, BatchOutcome};
use s3db::{Backend, Cas, DeleteOutcome, LocalBackend, LocalEngine, LocalParams, RequestCache};
use std::future::Future;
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
        inner: LocalBackend::new(&LocalParams::new(
            dir.path().join("bucket").to_string_lossy().into_owned(),
            LocalEngine::Redb,
        )),
        first: Semaphore::new(1),
        read: Semaphore::new(0),
        release: Semaphore::new(0),
    });
    assert_eq!(slow.put_cas("k", b"old".to_vec(), None).await.unwrap(), Cas::Ok);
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
            cache.delete("k").await.unwrap().ensure_complete().unwrap();
        })
    });
    assert_eq!(after_delete.await, None, "delete");

    let after_delete_many = read_after(|cache, _, _| {
        Box::pin(async move {
            cache
                .delete_many(&["k".to_string()])
                .await
                .unwrap()
                .ensure_complete()
                .unwrap();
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

/// Applies each write only once `land` allows it and never confirms it, the way
/// a commit on a blocking thread or a request already sent carries on after its
/// caller has stopped waiting, or has been told it failed.
#[derive(Debug)]
struct Unanswered {
    inner: Arc<LocalBackend>,
    started: Arc<Semaphore>,
    land: Arc<Semaphore>,
    landed: Arc<Semaphore>,
    ending: Ending,
}

/// How the caller learns nothing about its write.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Ending {
    /// It stops waiting.
    Cancelled,
    /// It gets an error.
    Failed,
}

impl Unanswered {
    async fn apply<F>(&self, write: impl FnOnce(Arc<LocalBackend>) -> F) -> Result<()>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let (write, land, landed) = (write(self.inner.clone()), self.land.clone(), self.landed.clone());
        tokio::spawn(async move {
            land.acquire().await.unwrap().forget();
            write.await;
            landed.add_permits(1);
        });
        self.started.add_permits(1);
        if self.ending == Ending::Failed {
            anyhow::bail!("reply lost");
        }
        std::future::pending().await
    }
}

#[async_trait::async_trait]
impl AtomicBackend for Unanswered {
    async fn commit_batch(&self, ops: Vec<BatchOp>) -> Result<BatchOutcome> {
        self.apply(|inner| async move {
            inner.as_atomic().unwrap().commit_batch(ops).await.unwrap();
        })
        .await?;
        unreachable!()
    }
}

#[async_trait::async_trait]
impl Backend for Unanswered {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    fn as_atomic(&self) -> Option<&dyn AtomicBackend> {
        Some(self)
    }
    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.inner.get(key).await
    }
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        let (key, etag) = (key.to_string(), expected_etag.map(str::to_string));
        self.apply(|inner| async move {
            assert_eq!(inner.put_cas(&key, body, etag.as_deref()).await.unwrap(), Cas::Ok);
        })
        .await?;
        unreachable!()
    }
    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        let key = key.to_string();
        self.apply(|inner| async move {
            inner.delete(&key).await.unwrap().ensure_complete().unwrap();
        })
        .await?;
        unreachable!()
    }
    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        let keys = keys.to_vec();
        self.apply(|inner| async move {
            inner.delete_many(&keys).await.unwrap().ensure_complete().unwrap();
        })
        .await?;
        unreachable!()
    }
    async fn delete_cas(&self, key: &str, expected_etag: &str) -> Result<Cas> {
        let (key, etag) = (key.to_string(), expected_etag.to_string());
        self.apply(|inner| async move {
            assert_eq!(inner.delete_cas(&key, &etag).await.unwrap(), Cas::Ok);
        })
        .await?;
        unreachable!()
    }
    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        self.inner.list_prefix(prefix).await
    }
    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.inner.get_range(key, offset, len).await
    }
    #[cfg(feature = "streaming")]
    async fn put_stream(&self, key: &str, source: &Path) -> Result<()> {
        let (key, source) = (key.to_string(), source.to_path_buf());
        self.apply(|inner| async move { inner.put_stream(&key, &source).await.unwrap() })
            .await
    }
    #[cfg(feature = "streaming")]
    async fn get_stream(&self, key: &str, dest: &Path) -> Result<()> {
        self.inner.get_stream(key, dest).await
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Lands {
    BeforeTheCancel,
    AfterTheCancel,
}

/// Cancels or fails `write` through the cache and returns what the cache
/// answers once the write has been applied all the same.
async fn read_after_unanswered(write: Write, ending: Ending, lands: Lands) -> Option<Vec<u8>> {
    let dir = tempfile::tempdir().unwrap();
    let backend = Arc::new(Unanswered {
        inner: Arc::new(LocalBackend::new(&LocalParams::new(
            dir.path().join("bucket").to_string_lossy().into_owned(),
            LocalEngine::Redb,
        ))),
        started: Arc::new(Semaphore::new(0)),
        land: Arc::new(Semaphore::new(0)),
        landed: Arc::new(Semaphore::new(0)),
        ending,
    });
    assert_eq!(
        backend.inner.put_cas("k", b"old".to_vec(), None).await.unwrap(),
        Cas::Ok
    );
    let etag = backend.inner.get("k").await.unwrap().1.unwrap();
    let cache = Arc::new(RequestCache::new(backend.clone()));
    assert_eq!(cache.get("k").await.unwrap().0, b"old");

    let writer = cache.clone();
    let source = dir.path().to_path_buf();
    let writer = tokio::spawn(async move { write(&writer, &etag, &source).await });
    backend.started.acquire().await.unwrap().forget();
    if lands == Lands::BeforeTheCancel {
        backend.land.add_permits(1);
        backend.landed.acquire().await.unwrap().forget();
    }
    match ending {
        Ending::Cancelled => {
            writer.abort();
            assert!(writer.await.unwrap_err().is_cancelled());
        }
        Ending::Failed => writer.await.unwrap(),
    }
    if lands == Lands::AfterTheCancel {
        // A read in between may still see the old value, but must not keep it.
        assert_eq!(cache.get("k").await.unwrap().0, b"old");
        backend.land.add_permits(1);
        backend.landed.acquire().await.unwrap().forget();
    }

    let (body, etag) = cache.get("k").await.unwrap();
    etag.map(|_| body)
}

#[tokio::test]
async fn an_unanswered_write_leaves_no_old_value_behind() {
    let new = Some(&b"new"[..]);
    let put: Write = |cache, etag, _| {
        Box::pin(async move {
            drop(cache.put_cas("k", b"new".to_vec(), Some(etag)).await);
        })
    };
    let batch: Write = |cache, etag, _| {
        Box::pin(async move {
            let put = BatchOp::Put {
                key: "k".into(),
                body: b"new".to_vec(),
                expected_etag: Some(etag.to_string()),
            };
            drop(cache.as_atomic().unwrap().commit_batch(vec![put]).await);
        })
    };
    let delete: Write = |cache, _, _| {
        Box::pin(async move {
            drop(cache.delete("k").await);
        })
    };
    let delete_many: Write = |cache, _, _| {
        Box::pin(async move {
            drop(cache.delete_many(&["k".to_string()]).await);
        })
    };
    let delete_cas: Write = |cache, etag, _| {
        Box::pin(async move {
            drop(cache.delete_cas("k", etag).await);
        })
    };
    let writes = [
        ("put_cas", put, new),
        ("commit_batch", batch, new),
        ("delete", delete, None),
        ("delete_many", delete_many, None),
        ("delete_cas", delete_cas, None),
    ];

    for ending in [Ending::Cancelled, Ending::Failed] {
        for lands in [Lands::BeforeTheCancel, Lands::AfterTheCancel] {
            for (name, write, expected) in writes {
                let read = read_after_unanswered(write, ending, lands).await;
                assert_eq!(read.as_deref(), expected, "{name}, {ending:?}, lands {lands:?}");
            }
        }
    }
}

#[cfg(feature = "streaming")]
#[tokio::test]
async fn an_unanswered_upload_leaves_no_old_value_behind() {
    let upload: Write = |cache, _, dir| {
        Box::pin(async move {
            let source = dir.join("source");
            std::fs::write(&source, b"new").unwrap();
            drop(cache.put_stream("k", &source).await);
        })
    };
    for ending in [Ending::Cancelled, Ending::Failed] {
        for lands in [Lands::BeforeTheCancel, Lands::AfterTheCancel] {
            let read = read_after_unanswered(upload, ending, lands).await;
            assert_eq!(read.as_deref(), Some(&b"new"[..]), "{ending:?}, lands {lands:?}");
        }
    }
}
