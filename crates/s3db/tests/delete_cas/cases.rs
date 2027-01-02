use super::LocalBackend;
use anyhow::{Result, anyhow};
use s3db::{
    Backend, CacheConfig, CachedBackend, Cas, DeleteOutcome, ErrorKind, LocalEngine, LocalParams, RequestCache,
    ResilienceConfig, RetryBackend, ThrottledBackend, delete_object_cas,
};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

#[allow(deprecated)]
fn engines(root: &Path) -> [(&'static str, Arc<dyn Backend>); 2] {
    let backend = |dir: &str, engine| -> Arc<dyn Backend> {
        Arc::new(LocalBackend::new(&LocalParams::new(
            root.join(dir).to_string_lossy().into_owned(),
            engine,
        )))
    };
    [
        ("files", backend("files", LocalEngine::Files)),
        ("redb", backend("redb", LocalEngine::Redb)),
    ]
}

async fn etag(backend: &dyn Backend, key: &str) -> Option<String> {
    backend.get(key).await.unwrap().1
}

#[tokio::test]
async fn a_matching_etag_deletes_the_key() {
    let dir = tempfile::tempdir().unwrap();
    for (engine, backend) in engines(dir.path()) {
        assert_eq!(backend.put_cas("k", b"v1".to_vec(), None).await.unwrap(), Cas::Ok);
        let current = etag(backend.as_ref(), "k").await.unwrap();

        assert_eq!(backend.delete_cas("k", &current).await.unwrap(), Cas::Ok, "{engine}");
        assert_eq!(backend.get("k").await.unwrap(), (Vec::new(), None), "{engine}");
        assert!(backend.list_prefix("").await.unwrap().is_empty(), "{engine}");
    }
}

/// The case this exists for: a write between the caller's read and its
/// delete survives, and the caller learns about it.
#[tokio::test]
async fn an_edit_after_the_read_is_not_deleted() {
    let dir = tempfile::tempdir().unwrap();
    for (engine, backend) in engines(dir.path()) {
        assert_eq!(backend.put_cas("k", b"v1".to_vec(), None).await.unwrap(), Cas::Ok);
        let read = etag(backend.as_ref(), "k").await.unwrap();
        assert_eq!(
            backend.put_cas("k", b"v2".to_vec(), Some(&read)).await.unwrap(),
            Cas::Ok
        );

        assert_eq!(backend.delete_cas("k", &read).await.unwrap(), Cas::Conflict, "{engine}");
        assert_eq!(backend.get("k").await.unwrap().0, b"v2", "{engine}");
    }
}

#[tokio::test]
async fn a_missing_key_is_a_conflict() {
    let dir = tempfile::tempdir().unwrap();
    for (engine, backend) in engines(dir.path()) {
        assert_eq!(
            backend.delete_cas("absent", "1").await.unwrap(),
            Cas::Conflict,
            "{engine}"
        );
        assert_eq!(etag(backend.as_ref(), "absent").await, None, "{engine}");
    }
}

/// A cached read must not hide either outcome: a landed delete reads as
/// gone, and a conflict reads the edit that caused it.
#[tokio::test]
async fn caching_layers_drop_the_key_on_every_outcome() {
    let dir = tempfile::tempdir().unwrap();
    for (engine, store) in engines(dir.path()) {
        let layers: [(&str, Arc<dyn Backend>); 2] = [
            (
                "CachedBackend",
                Arc::new(CachedBackend::new(Arc::clone(&store), CacheConfig::default())),
            ),
            ("RequestCache", Arc::new(RequestCache::new(Arc::clone(&store)))),
        ];
        for (layer, cached) in layers {
            assert_eq!(store.put_cas("k", b"v1".to_vec(), None).await.unwrap(), Cas::Ok);
            let read = etag(cached.as_ref(), "k").await.unwrap();
            let fresh = etag(store.as_ref(), "k").await;
            assert_eq!(
                store.put_cas("k", b"v2".to_vec(), fresh.as_deref()).await.unwrap(),
                Cas::Ok
            );

            assert_eq!(cached.delete_cas("k", &read).await.unwrap(), Cas::Conflict);
            assert_eq!(cached.get("k").await.unwrap().0, b"v2", "{engine}/{layer}");

            let current = etag(cached.as_ref(), "k").await.unwrap();
            assert_eq!(cached.delete_cas("k", &current).await.unwrap(), Cas::Ok);
            assert_eq!(cached.get("k").await.unwrap().1, None, "{engine}/{layer}");
        }
    }
}

/// Lands the first `delete_cas` and then reports a transport error, as a
/// connection dropped after the request was sent.
#[derive(Debug)]
struct LoseFirstDeleteReply {
    inner: Arc<dyn Backend>,
    armed: AtomicBool,
}

#[async_trait::async_trait]
impl Backend for LoseFirstDeleteReply {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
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
        let outcome = self.inner.delete_cas(key, expected_etag).await?;
        if self.armed.swap(false, Ordering::SeqCst) {
            return Err(anyhow!("connection reset after the request was sent"));
        }
        Ok(outcome)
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

#[track_caller]
fn assert_in_doubt(deleted: Result<Cas>) {
    let error = deleted.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Unconfirmed, "{error:#}");
    assert!(!s3db::backend::is_permanent(&error), "{error:#}");
    assert!(error.to_string().contains("couldn't tell whether"), "{error:#}");
}

/// The retry of a delete whose reply was lost finds the key gone. Nothing tells it from the next test, where another
/// one deleted it, so neither may say that this one did.
#[tokio::test]
async fn a_retried_delete_whose_first_attempt_landed_is_unconfirmed() {
    let dir = tempfile::tempdir().unwrap();
    let [(_, store), _] = engines(dir.path());
    assert_eq!(store.put_cas("k", b"v1".to_vec(), None).await.unwrap(), Cas::Ok);
    let current = etag(store.as_ref(), "k").await.unwrap();
    let flaky = Arc::new(LoseFirstDeleteReply {
        inner: Arc::clone(&store),
        armed: AtomicBool::new(true),
    });
    let retrying = RetryBackend::new(flaky, 2, Duration::from_millis(1));

    assert_in_doubt(retrying.delete_cas("k", &current).await);
    assert_eq!(etag(store.as_ref(), "k").await, None);
    // Asked again, nothing of that one is unknown any more.
    assert_eq!(retrying.delete_cas("k", &current).await.unwrap(), Cas::Conflict);
}

/// The first attempt does nothing and gets no answer, as somebody else has deleted that version, or replaced it and
/// deleted theirs. This call deleted nothing, and said that it had.
#[tokio::test]
async fn a_key_that_somebody_else_deleted_is_not_taken_for_this_ones_delete() {
    let dir = tempfile::tempdir().unwrap();
    for (engine, store) in engines(dir.path()) {
        for replaces in [false, true] {
            assert_eq!(store.put_cas("k", b"v1".to_vec(), None).await.unwrap(), Cas::Ok);
            let read = etag(store.as_ref(), "k").await.unwrap();
            let mut theirs = read.clone();
            if replaces {
                assert_eq!(store.put_cas("k", b"v2".to_vec(), Some(&read)).await.unwrap(), Cas::Ok);
                theirs = etag(store.as_ref(), "k").await.unwrap();
            }
            let flaky = Arc::new(LoseFirstDeleteReply {
                inner: Arc::clone(&store),
                armed: AtomicBool::new(true),
            });
            assert_eq!(store.delete_cas("k", &theirs).await.unwrap(), Cas::Ok);
            let retrying = RetryBackend::new(flaky, 2, Duration::from_millis(1));

            let deleted = retrying.delete_cas("k", &read).await;

            assert!(deleted.is_err(), "{engine} {replaces}: {deleted:?}");
            assert_in_doubt(deleted);
        }
    }
}

/// Over a circuit breaker that opens with the first failure.
fn breaking_at_once(inner: Arc<dyn Backend>, open_duration: Duration) -> Arc<ThrottledBackend> {
    let config = ResilienceConfig::default();
    let breaker = config.circuit_breaker.with_failure_threshold(1);
    let config = config.with_circuit_breaker(breaker.with_open_duration(open_duration));
    Arc::new(ThrottledBackend::new(inner, &config))
}

/// None of them can have deleted the key, so that it isn't there is a conflict as at the first attempt.
#[tokio::test]
async fn a_delete_after_attempts_that_were_not_sent_did_not_delete_what_is_gone() {
    let dir = tempfile::tempdir().unwrap();
    let [(_, store), _] = engines(dir.path());
    let flaky = Arc::new(LoseFirstDeleteReply {
        inner: store,
        armed: AtomicBool::new(true),
    });
    let throttled = breaking_at_once(flaky, Duration::from_millis(100));
    throttled.delete_cas("other", "1").await.unwrap_err();
    let retrying = RetryBackend::new(throttled, 1000, Duration::from_millis(1));

    assert_eq!(retrying.delete_cas("k", "1").await.unwrap(), Cas::Conflict);
}

/// The error of the last attempt says that nothing was sent, which goes for that one alone.
#[tokio::test]
async fn a_breaker_that_opens_after_a_delete_landed_is_no_proof_that_it_did_not() {
    let dir = tempfile::tempdir().unwrap();
    let [(_, store), _] = engines(dir.path());
    assert_eq!(store.put_cas("k", b"v1".to_vec(), None).await.unwrap(), Cas::Ok);
    let current = etag(store.as_ref(), "k").await.unwrap();
    let flaky = Arc::new(LoseFirstDeleteReply {
        inner: Arc::clone(&store),
        armed: AtomicBool::new(true),
    });
    let throttled = breaking_at_once(flaky, Duration::from_secs(60));
    let retrying = RetryBackend::new(throttled, 2, Duration::from_millis(1));

    let error = retrying.delete_cas("k", &current).await.unwrap_err();

    assert_eq!(etag(store.as_ref(), "k").await, None);
    assert_in_doubt(Err(error));
}

/// A backend whose store has no conditional delete, which says so.
#[derive(Debug)]
struct External(Arc<dyn Backend>);

#[async_trait::async_trait]
impl Backend for External {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.0.get(key).await
    }

    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        self.0.put_cas(key, body, expected_etag).await
    }

    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        self.0.delete(key).await
    }

    async fn delete_cas(&self, key: &str, _: &str) -> Result<Cas> {
        Err(s3db::backend::permanent(anyhow::anyhow!(
            "{key}: this backend has no conditional delete"
        )))
    }

    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        self.0.delete_many(keys).await
    }

    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        self.0.list_prefix(prefix).await
    }

    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.0.get_range(key, offset, len).await
    }

    #[cfg(feature = "streaming")]
    async fn put_stream(&self, key: &str, source: &Path) -> Result<()> {
        self.0.put_stream(key, source).await
    }

    #[cfg(feature = "streaming")]
    async fn get_stream(&self, key: &str, dest: &Path) -> Result<()> {
        self.0.get_stream(key, dest).await
    }
}

/// No silent fallback to read-then-delete: the call fails, the key stays,
/// and a retrying layer doesn't keep trying.
#[tokio::test]
async fn a_backend_without_conditional_delete_fails_and_keeps_the_key() {
    let dir = tempfile::tempdir().unwrap();
    let [(_, store), _] = engines(dir.path());
    assert_eq!(store.put_cas("k", b"v1".to_vec(), None).await.unwrap(), Cas::Ok);
    let current = etag(store.as_ref(), "k").await.unwrap();
    let external = Arc::new(External(Arc::clone(&store)));
    let retrying = RetryBackend::new(external, 5, Duration::from_secs(60));

    let started = std::time::Instant::now();
    assert!(retrying.delete_cas("k", &current).await.is_err());
    assert!(
        started.elapsed() < Duration::from_secs(30),
        "a permanent error is not retried"
    );
    assert_eq!(store.get("k").await.unwrap().0, b"v1");
}

/// The free function for raw keys asks the same of a store that has conditional deletes,
/// and fails like the method on one that has none: it never turns into a plain delete.
#[tokio::test]
async fn delete_object_cas_keeps_to_the_etag_on_every_backend() {
    let dir = tempfile::tempdir().unwrap();
    for (engine, store) in engines(dir.path()) {
        assert_eq!(
            delete_object_cas(&*store, "k", "1").await.unwrap(),
            Cas::Conflict,
            "{engine}"
        );
        assert_eq!(store.put_cas("k", b"v1".to_vec(), None).await.unwrap(), Cas::Ok);
        let stale = etag(&*store, "k").await.unwrap();
        assert_eq!(store.put_cas("k", b"v2".to_vec(), Some(&stale)).await.unwrap(), Cas::Ok);
        assert_eq!(
            delete_object_cas(&*store, "k", &stale).await.unwrap(),
            Cas::Conflict,
            "{engine}"
        );

        let current = etag(&*store, "k").await.unwrap();
        let err = delete_object_cas(&External(Arc::clone(&store)), "k", &current)
            .await
            .unwrap_err();
        assert_eq!(ErrorKind::of(&err), ErrorKind::Refused, "{engine}: {err:#}");
        assert_eq!(store.get("k").await.unwrap().0, b"v2", "{engine}");

        assert_eq!(
            delete_object_cas(&*store, "k", &current).await.unwrap(),
            Cas::Ok,
            "{engine}"
        );
        assert!(store.list_prefix("").await.unwrap().is_empty(), "{engine}");
        assert_eq!(
            delete_object_cas(&*store, "k", &current).await.unwrap(),
            Cas::Conflict,
            "{engine}"
        );
    }
}
