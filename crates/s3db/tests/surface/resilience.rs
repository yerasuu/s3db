use anyhow::Result;
use s3db::ErrorKind;
use s3db::backend::{Backend, Cas, DeleteOutcome};
use s3db::resilience::*;
use s3db::{Cipher, CipherAlgorithm, Collection, Update};

#[cfg(feature = "streaming")]
use std::path::Path;

use std::sync::Arc;
use std::sync::atomic::Ordering;

use std::time::Duration;

use super::common;
use super::common::RecordingMetrics;
use std::sync::atomic::AtomicUsize;

fn local(root: &std::path::Path) -> Arc<dyn Backend> {
    Arc::new(common::files_backend(root))
}

#[derive(Debug)]
struct FlakyBackend {
    inner: Arc<dyn Backend>,
    fail_next: AtomicUsize,
}

#[async_trait::async_trait]
impl Backend for FlakyBackend {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        if self.fail_next.load(Ordering::SeqCst) > 0 {
            self.fail_next.fetch_sub(1, Ordering::SeqCst);
            anyhow::bail!("simulated transient failure");
        }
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

#[tokio::test]
async fn retry_backend_succeeds_after_transient_failures() {
    let dir = tempfile::tempdir().unwrap();
    let inner = local(dir.path());
    assert_eq!(inner.put_cas("k", b"v".to_vec(), None).await.unwrap(), Cas::Ok);
    let flaky: Arc<dyn Backend> = Arc::new(FlakyBackend {
        inner,
        fail_next: AtomicUsize::new(2),
    });
    let retry = RetryBackend::new(flaky, 3, Duration::from_millis(1));

    let (bytes, _) = retry.get("k").await.unwrap();
    assert_eq!(bytes, b"v");
}

#[tokio::test]
async fn retry_backend_gives_up_after_max_retries() {
    let dir = tempfile::tempdir().unwrap();
    let inner = local(dir.path());
    let flaky: Arc<dyn Backend> = Arc::new(FlakyBackend {
        inner,
        fail_next: AtomicUsize::new(10),
    });
    let retry = RetryBackend::new(flaky, 2, Duration::from_millis(1));

    assert!(retry.get("k").await.is_err());
}

/// Simulates the exact scenario `run_put_cas`'s confirming read exists for:
/// the very first `put_cas` attempt actually commits server-side (delegates
/// for real), but the client never sees that response (a dropped
/// connection) -- so `RetryBackend` retries the same conditional write,
/// which now fails its own precondition against the object it just wrote.
/// From then on `get` fails a fixed number of times, so a test can prove
/// the confirming read itself now retries past a transient failure instead
/// of reporting a false `Conflict` on the first hiccup.
#[derive(Debug)]
struct FirstWriteLandsButReportsFailure {
    inner: Arc<dyn Backend>,
    get_fail_next: AtomicUsize,
    put_cas_calls: AtomicUsize,
}

#[async_trait::async_trait]
impl Backend for FirstWriteLandsButReportsFailure {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        if self.put_cas_calls.load(Ordering::SeqCst) > 0 && self.get_fail_next.load(Ordering::SeqCst) > 0 {
            self.get_fail_next.fetch_sub(1, Ordering::SeqCst);
            anyhow::bail!("simulated transient failure on the confirming read");
        }
        self.inner.get(key).await
    }
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        if self.put_cas_calls.fetch_add(1, Ordering::SeqCst) == 0 {
            assert_eq!(self.inner.put_cas(key, body, expected_etag).await.unwrap(), Cas::Ok);
            anyhow::bail!("simulated dropped connection after the write actually committed");
        }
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

/// Regression test: the confirming read used to be a single, unretried
/// `get` -- a transient failure on it fell through to reporting `Conflict`
/// even though the write had actually landed, misleading the caller into
/// believing it lost a race it really won.
#[tokio::test]
async fn run_put_cas_retries_the_confirming_read_instead_of_reporting_a_false_conflict() {
    let dir = tempfile::tempdir().unwrap();
    let flaky: Arc<dyn Backend> = Arc::new(FirstWriteLandsButReportsFailure {
        inner: local(dir.path()),
        get_fail_next: AtomicUsize::new(2),
        put_cas_calls: AtomicUsize::new(0),
    });
    let retry = RetryBackend::new(flaky, 5, Duration::from_millis(1));

    let outcome = retry.put_cas("k", b"v".to_vec(), None).await.unwrap();

    assert_eq!(
        outcome,
        Cas::Ok,
        "must recognize its own write landed despite the confirming read's transient failures"
    );
}

/// The write landed, and every read that could have told failed. Reported as a
/// `Conflict`, `update` would read the counter back and add to it again.
#[tokio::test]
async fn an_update_whose_landed_write_cannot_be_confirmed_is_not_applied_twice() {
    let dir = tempfile::tempdir().unwrap();
    let flaky: Arc<dyn Backend> = Arc::new(FirstWriteLandsButReportsFailure {
        inner: local(dir.path()),
        get_fail_next: AtomicUsize::new(2),
        put_cas_calls: AtomicUsize::new(0),
    });
    let retry = RetryBackend::new(flaky, 1, Duration::from_millis(1));
    let cipher = Cipher::from_key(&[7; 32], CipherAlgorithm::default());
    let counters = Collection::new("counters");

    let updated = counters
        .update(&retry, &cipher, "c", |count: &mut u64| {
            *count += 1;
            Ok(Update::Write)
        })
        .await;

    assert!(updated.is_err(), "{updated:?}");
    let (count, _) = counters.get::<u64>(&retry, &cipher, "c").await.unwrap();
    assert_eq!(count, Some(1));
}

/// The first `delete_cas` removes the key and loses the reply, and every read
/// that could have told then fails.
#[derive(Debug)]
struct DeleteLandsUnconfirmable {
    inner: Arc<dyn Backend>,
    delete_cas_calls: AtomicUsize,
}

#[async_trait::async_trait]
impl Backend for DeleteLandsUnconfirmable {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        if self.delete_cas_calls.load(Ordering::SeqCst) > 0 {
            anyhow::bail!("simulated transient failure on the confirming read");
        }
        self.inner.get(key).await
    }
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        self.inner.put_cas(key, body, expected_etag).await
    }
    async fn delete_cas(&self, key: &str, expected_etag: &str) -> Result<Cas> {
        if self.delete_cas_calls.fetch_add(1, Ordering::SeqCst) == 0 {
            assert_eq!(self.inner.delete_cas(key, expected_etag).await.unwrap(), Cas::Ok);
            anyhow::bail!("simulated dropped connection after the delete actually landed");
        }
        self.inner.delete_cas(key, expected_etag).await
    }
    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        self.inner.delete(key).await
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

/// Reported as a `Conflict`, it reads as "somebody else's value is there".
#[tokio::test]
async fn a_delete_that_cannot_be_confirmed_is_an_error_not_a_conflict() {
    let dir = tempfile::tempdir().unwrap();
    let inner = local(dir.path());
    assert_eq!(inner.put_cas("k", b"v".to_vec(), None).await.unwrap(), Cas::Ok);
    let (_, etag) = inner.get("k").await.unwrap();
    let flaky: Arc<dyn Backend> = Arc::new(DeleteLandsUnconfirmable {
        inner,
        delete_cas_calls: AtomicUsize::new(0),
    });
    let retry = RetryBackend::new(flaky, 1, Duration::from_millis(1));

    let deleted = retry.delete_cas("k", &etag.unwrap()).await;

    let error = deleted.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Unconfirmed, "{error:#}");
}

#[tokio::test]
async fn circuit_breaker_opens_after_consecutive_failures_and_fails_fast() {
    let dir = tempfile::tempdir().unwrap();
    let inner = local(dir.path());
    let always_fails: Arc<dyn Backend> = Arc::new(FlakyBackend {
        inner,
        fail_next: AtomicUsize::new(usize::MAX),
    });
    let config = {
        let mut outer = ResilienceConfig::default();
        outer.circuit_breaker = {
            let mut built = CircuitBreakerConfig::default();
            built.failure_threshold = 2;
            built.open_duration = Duration::from_secs(60);
            built
        };
        outer
    };
    let throttled = ThrottledBackend::new(always_fails, &config);

    let err1 = throttled.get("k").await.unwrap_err();
    assert!(format!("{err1:#}").contains("simulated"));
    let err2 = throttled.get("k").await.unwrap_err();
    assert!(format!("{err2:#}").contains("simulated"));
    // Breaker should now be open: a third call fails fast without even
    // reaching the inner backend's own error message.
    let err3 = throttled.get("k").await.unwrap_err();
    assert!(format!("{err3:#}").contains("circuit breaker open"));
}

/// Fails every write, serves every read -- a real shape for a backend with
/// a quota exhausted, a read-only window, or a credential that only lost
/// write permission.
#[derive(Debug)]
struct WriteFailingBackend {
    inner: Arc<dyn Backend>,
}

#[async_trait::async_trait]
impl Backend for WriteFailingBackend {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.inner.get(key).await
    }
    async fn put_cas(&self, _key: &str, _body: Vec<u8>, _expected_etag: Option<&str>) -> Result<Cas> {
        anyhow::bail!("simulated write failure")
    }
    async fn delete(&self, _key: &str) -> Result<DeleteOutcome> {
        anyhow::bail!("simulated write failure")
    }
    async fn delete_cas(&self, _key: &str, _etag: &str) -> Result<Cas> {
        anyhow::bail!("simulated write failure")
    }
    async fn delete_many(&self, _keys: &[String]) -> Result<DeleteOutcome> {
        anyhow::bail!("simulated write failure")
    }
    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        self.inner.list_prefix(prefix).await
    }
    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.inner.get_range(key, offset, len).await
    }
    #[cfg(feature = "streaming")]
    async fn put_stream(&self, _key: &str, _source: &Path) -> Result<()> {
        anyhow::bail!("simulated write failure")
    }
    #[cfg(feature = "streaming")]
    async fn get_stream(&self, key: &str, dest: &Path) -> Result<()> {
        self.inner.get_stream(key, dest).await
    }
}

/// Each lane carries its own breaker, so a write path failing hard enough to
/// trip its own breaker leaves the read lane untouched. With one breaker
/// shared across the layer, these write failures fail-fast every read too --
/// even though reads were never the thing that was broken.
#[tokio::test]
async fn a_failing_write_lane_does_not_trip_the_read_lane() {
    let dir = tempfile::tempdir().unwrap();
    let inner = local(dir.path());
    assert_eq!(inner.put_cas("k", b"v".to_vec(), None).await.unwrap(), Cas::Ok);
    let backend: Arc<dyn Backend> = Arc::new(WriteFailingBackend { inner });
    let config = {
        let mut outer = ResilienceConfig::default();
        outer.circuit_breaker = {
            let mut built = CircuitBreakerConfig::default();
            built.failure_threshold = 2;
            built.open_duration = Duration::from_secs(60);
            built
        };
        outer
    };
    let throttled = ThrottledBackend::new(backend, &config);

    // Trip the write lane's breaker.
    for _ in 0..2 {
        assert!(throttled.put_cas("k", b"v2".to_vec(), None).await.is_err());
    }
    let err = throttled.put_cas("k", b"v2".to_vec(), None).await.unwrap_err();
    assert!(
        format!("{err:#}").contains("circuit breaker open for writes"),
        "the write lane's breaker should be open: {err:#}"
    );

    // The read lane never failed, so it is still closed and serving.
    let (bytes, _etag) = throttled.get("k").await.unwrap();
    assert_eq!(bytes, b"v");
}

#[tokio::test]
async fn metered_backend_records_a_counter_per_call() {
    let dir = tempfile::tempdir().unwrap();
    let inner = local(dir.path());
    let metrics = Arc::new(RecordingMetrics::default());
    let metered = MeteredBackend::new(inner, metrics.clone());

    metered.get("k").await.unwrap();
    metered.get("k").await.unwrap();

    let counters = metrics.counters.lock().unwrap();
    assert_eq!(
        counters
            .iter()
            .filter(|(name, _)| name == "s3db_backend_get_total")
            .count(),
        2
    );
}

/// The cache sits above the throttle/breaker, so a key this process already
/// holds is served from it even once the backend is failing hard enough to
/// have tripped the breaker -- the moment a local copy is most worth having.
/// With the cache underneath (where this stack used to put it) the cached
/// read went through the breaker too and failed along with everything else.
#[tokio::test]
async fn a_cached_read_is_served_while_the_circuit_breaker_is_open() {
    let dir = tempfile::tempdir().unwrap();
    let flaky = Arc::new(FlakyBackend {
        inner: local(dir.path()),
        fail_next: AtomicUsize::new(0),
    });
    let mut config = ResilienceConfig::default();
    // One attempt per call, so each failed call is exactly one strike
    // against the breaker.
    config.max_retries = 0;
    config.circuit_breaker.failure_threshold = 2;
    config.circuit_breaker.open_duration = Duration::from_secs(60);
    let stack = build_resilient_backend(flaky.clone(), config, Arc::new(RecordingMetrics::default())).backend;

    // Write-through populates the cache with the confirmed bytes.
    assert_eq!(stack.put_cas("cached", b"v1".to_vec(), None).await.unwrap(), Cas::Ok);

    // From here the driver fails every read.
    flaky.fail_next.store(usize::MAX, Ordering::SeqCst);

    // Two misses to trip the breaker.
    for _ in 0..2 {
        assert!(stack.get("uncached").await.is_err());
    }
    let err = stack.get("uncached").await.unwrap_err();
    assert_eq!(ErrorKind::of(&err), ErrorKind::Unconfirmed, "{:#}", err);
    assert!(
        format!("{err:#}").contains("circuit breaker open"),
        "expected the breaker to be open: {err:#}"
    );

    // The cached key still reads, from the cache, without touching the driver.
    let (bytes, _etag) = stack.get("cached").await.unwrap();
    assert_eq!(bytes, b"v1");
}

not_over_ballots! {
    "a local inner is never spooled, and this one is the S3 driver",
#[tokio::test]
async fn build_resilient_backend_roundtrips_through_the_whole_stack() {
    let dir = tempfile::tempdir().unwrap();
    let inner = local(dir.path());
    let metrics = Arc::new(RecordingMetrics::default());
    let built = build_resilient_backend(inner, ResilienceConfig::default(), metrics);
    assert!(built.spool.is_none(), "a LocalBackend inner must never be spooled");
    let stack = built.backend;

    assert_eq!(stack.put_cas("k", b"v1".to_vec(), None).await.unwrap(), Cas::Ok);
    let (bytes, etag) = stack.get("k").await.unwrap();
    assert_eq!(bytes, b"v1");
    assert!(etag.is_some());
}
}

/// Forwards every method to `inner` -- stands in for "a real remote driver"
/// without needing network access: it isn't the `LocalBackend` type, so
/// `build_resilient_backend`'s local-detection can't mistake it for one.
#[derive(Debug)]
struct PassThroughBackend {
    inner: Arc<dyn Backend>,
}

#[async_trait::async_trait]
impl Backend for PassThroughBackend {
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

not_over_ballots! {
    "a local inner is never spooled, and this one is the S3 driver",
#[tokio::test]
async fn a_local_inner_never_gets_spooled() {
    let dir = tempfile::tempdir().unwrap();
    let inner = local(&dir.path().join("data"));
    let local_dir = dir.path().join("state");
    let config = {
        let mut built = ResilienceConfig::default();
        built.local_dir = local_dir.clone();
        built
    };
    let built = build_resilient_backend(inner, config, Arc::new(RecordingMetrics::default()));
    assert!(built.spool.is_none());
    let stack = built.backend;

    assert_eq!(stack.put_cas("k", b"v".to_vec(), None).await.unwrap(), Cas::Ok);

    assert!(
        !local_dir.join("spool").exists(),
        "a local inner must never be wrapped in SpooledBackend"
    );
}
}

#[tokio::test]
async fn a_non_local_inner_always_has_a_spool() {
    let dir = tempfile::tempdir().unwrap();
    let inner: Arc<dyn Backend> = Arc::new(PassThroughBackend {
        inner: local(&dir.path().join("data")),
    });
    let local_dir = dir.path().join("state");
    let config = {
        let mut built = ResilienceConfig::default();
        built.local_dir = local_dir.clone();
        built
    };
    let built = build_resilient_backend(inner, config, Arc::new(RecordingMetrics::default()));
    let spool = built.spool.clone().expect("a non-local inner must always have one");
    let stack = built.backend;

    assert_eq!(stack.put_cas("k", b"v".to_vec(), None).await.unwrap(), Cas::Ok);

    assert!(!local_dir.join("spool").exists(), "nothing is queued unless asked for");
    assert_eq!(
        spool.recover_pending().await.unwrap(),
        s3db::spool::RecoveryReport::default(),
        "a normal successful write must leave nothing pending"
    );
    spool.enqueue("later", b"v".to_vec(), None).await.unwrap();
    assert_eq!(spool.recover_pending().await.unwrap().resolved, 1);
    assert_eq!(stack.get("later").await.unwrap().0, b"v");
}
