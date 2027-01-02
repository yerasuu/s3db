use super::LocalBackend;
use anyhow::{Result, anyhow};
use s3db::backend::{is_permanent, permanent};
use s3db::{Backend, Cas, DeleteOutcome, ErrorKind, LocalEngine, LocalParams, RetryBackend};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

const KEY: &str = "k";

/// Its first write or delete gets no answer, and every later one is refused.
#[derive(Debug)]
struct RevokedMidway {
    inner: LocalBackend,
    /// Whether the unanswered one is carried out.
    lands: bool,
    is_first_answered: bool,
    is_read_refused: AtomicBool,
    writes: AtomicUsize,
}

impl RevokedMidway {
    /// `Ok` if the request is to be carried out before its reply is lost.
    fn arrive(&self) -> Result<()> {
        let is_first = self.writes.fetch_add(1, Ordering::SeqCst) == 0;
        match (is_first, self.is_first_answered) {
            (true, false) if self.lands => Ok(()),
            (true, false) => Err(anyhow!("connection reset")),
            _ => Err(permanent(anyhow!("403 forbidden"))),
        }
    }
}

#[async_trait::async_trait]
impl Backend for RevokedMidway {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        if self.is_read_refused.load(Ordering::SeqCst) {
            return Err(permanent(anyhow!("403 forbidden read")));
        }
        self.inner.get(key).await
    }
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        self.arrive()?;
        assert_eq!(self.inner.put_cas(key, body, expected_etag).await?, Cas::Ok);
        Err(anyhow!("connection reset"))
    }
    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        self.arrive()?;
        self.inner.delete(key).await?.ensure_complete()?;
        Err(anyhow!("connection reset"))
    }
    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        self.arrive()?;
        self.inner.delete_many(keys).await?.ensure_complete()?;
        Err(anyhow!("connection reset"))
    }
    async fn delete_cas(&self, key: &str, expected_etag: &str) -> Result<Cas> {
        self.arrive()?;
        assert_eq!(self.inner.delete_cas(key, expected_etag).await?, Cas::Ok);
        Err(anyhow!("connection reset"))
    }
    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        self.inner.list_prefix(prefix).await
    }
    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.inner.get_range(key, offset, len).await
    }
}

struct Setup {
    _dir: tempfile::TempDir,
    store: Arc<RevokedMidway>,
    retry: RetryBackend,
    etag: Option<String>,
}

/// With `before` at [`KEY`], if anything.
async fn setup(lands: bool, before: Option<&[u8]>) -> Setup {
    setup_with(lands, before, false).await
}

#[allow(deprecated)]
async fn setup_with(lands: bool, before: Option<&[u8]>, is_first_answered: bool) -> Setup {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().to_string_lossy().into_owned();
    let inner = LocalBackend::new(&LocalParams::new(root, LocalEngine::Files));
    if let Some(body) = before {
        assert_eq!(inner.put_cas(KEY, body.to_vec(), None).await.unwrap(), Cas::Ok);
    }
    let etag = inner.get(KEY).await.unwrap().1;
    let store = Arc::new(RevokedMidway {
        inner,
        lands,
        is_first_answered,
        is_read_refused: AtomicBool::new(false),
        writes: AtomicUsize::new(0),
    });
    let retry = RetryBackend::new(store.clone(), 3, Duration::from_millis(1));
    Setup {
        _dir: dir,
        store,
        retry,
        etag,
    }
}

#[track_caller]
fn assert_in_doubt<T: std::fmt::Debug>(result: Result<T>) {
    let error = result.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Unconfirmed, "{error:#}");
    assert!(!is_permanent(&error), "it would read as nothing done: {error:#}");
    assert!(format!("{error:#}").contains("403 forbidden"), "{error:#}");
}

#[tokio::test]
async fn a_write_that_landed_before_the_refusal_is_ok() {
    for before in [None, Some(b"old".as_slice())] {
        let s = setup(true, before).await;

        let put = s.retry.put_cas(KEY, b"new".to_vec(), s.etag.as_deref()).await;

        assert_eq!(put.unwrap(), Cas::Ok);
    }
}

/// Not the refusal, though the key is as it was: the first request may still arrive.
#[tokio::test]
async fn a_write_not_found_after_the_refusal_is_unconfirmed() {
    for before in [None, Some(b"old".as_slice())] {
        let s = setup(false, before).await;

        assert_in_doubt(s.retry.put_cas(KEY, b"new".to_vec(), s.etag.as_deref()).await);
    }
}

/// An absent key reads as an empty body.
#[tokio::test]
async fn an_empty_object_that_did_not_land_is_not_taken_for_written() {
    let s = setup(false, None).await;

    assert_in_doubt(s.retry.put_cas(KEY, Vec::new(), None).await);
}

#[tokio::test]
async fn a_write_that_cannot_be_read_back_is_unconfirmed() {
    let s = setup(true, None).await;
    s.store.is_read_refused.store(true, Ordering::SeqCst);

    assert_in_doubt(s.retry.put_cas(KEY, b"new".to_vec(), None).await);
}

/// Unlike a write, which is known by its body: that the key is gone doesn't say who deleted it.
#[tokio::test]
async fn a_conditional_delete_that_finds_the_key_gone_after_the_refusal_is_unconfirmed() {
    for lands in [false, true] {
        let s = setup(lands, Some(b"old")).await;
        let etag = s.etag.unwrap();
        if !lands {
            assert_eq!(s.store.inner.delete_cas(KEY, &etag).await.unwrap(), Cas::Ok);
        }

        assert_in_doubt(s.retry.delete_cas(KEY, &etag).await);
    }
}

#[tokio::test]
async fn a_conditional_delete_that_left_the_key_or_cannot_be_read_back_is_unconfirmed() {
    for lands in [false, true] {
        let s = setup(lands, Some(b"old")).await;
        s.store.is_read_refused.store(lands, Ordering::SeqCst);

        assert_in_doubt(s.retry.delete_cas(KEY, s.etag.as_deref().unwrap()).await);
    }
}

#[tokio::test]
async fn a_plain_delete_refused_after_one_without_an_answer_is_unconfirmed() {
    let s = setup(true, Some(b"old")).await;
    assert_in_doubt(s.retry.delete(KEY).await);

    let s = setup(true, Some(b"old")).await;
    assert_in_doubt(s.retry.delete_many(&[KEY.to_string()]).await);
}

/// Callers fall back to something else on it, so it must not be lost where it is certain.
#[tokio::test]
async fn a_refusal_of_the_first_attempt_is_passed_on() {
    let s = setup_with(false, Some(b"old"), true).await;
    let etag = s.etag.as_deref().unwrap();

    let put = s.retry.put_cas(KEY, b"new".to_vec(), Some(etag)).await.unwrap_err();
    assert!(is_permanent(&put), "{put:#}");
    assert_eq!(s.store.writes.load(Ordering::SeqCst), 1);
}

/// The later attempt meets the first one, and the read that would tell is refused. That
/// refusal is of the read.
#[tokio::test]
async fn a_conflict_that_cannot_be_read_back_is_no_refusal() {
    #[derive(Debug)]
    struct Unreadable(RevokedMidway);

    #[async_trait::async_trait]
    impl Backend for Unreadable {
        fn as_any(&self) -> &dyn std::any::Any {
            self
        }
        async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
            self.0.get(key).await
        }
        async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
            match self.0.put_cas(key, body, expected_etag).await {
                Err(error) if is_permanent(&error) => Ok(Cas::Conflict),
                put => put,
            }
        }
        async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
            self.0.delete(key).await
        }
        async fn delete_cas(&self, key: &str, etag: &str) -> Result<Cas> {
            self.0.delete_cas(key, etag).await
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
    }

    let s = setup(true, None).await;
    drop(s.retry);
    let store = Arc::into_inner(s.store).unwrap();
    store.is_read_refused.store(true, Ordering::SeqCst);
    let retry = RetryBackend::new(Arc::new(Unreadable(store)), 1, Duration::from_millis(1));

    assert_in_doubt(retry.put_cas(KEY, b"new".to_vec(), None).await);
}

/// Nothing of this delete was sent before the refusal, so that the key isn't there is not its doing.
#[tokio::test]
async fn a_conditional_delete_refused_after_attempts_that_were_not_sent_is_a_refusal() {
    let s = setup(false, None).await;
    let config = s3db::ResilienceConfig::default();
    let breaker = config.circuit_breaker.with_failure_threshold(1);
    let config = config.with_circuit_breaker(breaker.with_open_duration(Duration::from_millis(100)));
    let throttled = Arc::new(s3db::ThrottledBackend::new(s.store.clone(), &config));
    throttled.delete_cas("other", "\"1\"").await.unwrap_err();

    let retry = RetryBackend::new(throttled, 1000, Duration::from_millis(1));
    let error = retry.delete_cas(KEY, "\"1\"").await.unwrap_err();

    assert!(is_permanent(&error), "{error:#}");
    assert_eq!(s.store.writes.load(Ordering::SeqCst), 2);
}

/// Over a circuit breaker that opens with the first failure.
fn breaking_at_once(store: Arc<RevokedMidway>) -> Arc<s3db::ThrottledBackend> {
    let config = s3db::ResilienceConfig::default();
    let breaker = config.circuit_breaker.with_failure_threshold(1);
    let config = config.with_circuit_breaker(breaker.with_open_duration(Duration::from_millis(100)));
    Arc::new(s3db::ThrottledBackend::new(store, &config))
}

/// Nothing of these deletes was sent before the refusal, which is therefore all there is to say.
#[tokio::test]
async fn a_delete_refused_after_attempts_that_were_not_sent_is_a_refusal() {
    for many in [false, true] {
        let s = setup(false, None).await;
        let throttled = breaking_at_once(s.store.clone());
        // Gets no answer, which opens the breaker.
        throttled.delete_cas("other", "\"1\"").await.unwrap_err();
        let retry = RetryBackend::new(throttled, 1000, Duration::from_millis(1));

        let deleted = match many {
            true => retry.delete_many(&[KEY.to_string()]).await,
            false => retry.delete(KEY).await,
        };

        let error = deleted.unwrap_err();
        assert!(is_permanent(&error), "{many}: {error:#}");
        assert_eq!(ErrorKind::of(&error), ErrorKind::Refused, "{many}: {error:#}");
        assert_eq!(s.store.writes.load(Ordering::SeqCst), 2, "{many}");
    }
}

/// The attempts that the breaker stopped take nothing away from the one that was sent before them.
#[tokio::test]
async fn a_delete_that_landed_before_the_breaker_opened_stays_in_doubt() {
    for many in [false, true] {
        let s = setup(true, Some(b"old")).await;
        let retry = RetryBackend::new(breaking_at_once(s.store.clone()), 1000, Duration::from_millis(1));

        let deleted = match many {
            true => retry.delete_many(&[KEY.to_string()]).await,
            false => retry.delete(KEY).await,
        };

        assert_in_doubt(deleted);
        assert_eq!(s.store.writes.load(Ordering::SeqCst), 2, "{many}");
    }
}
