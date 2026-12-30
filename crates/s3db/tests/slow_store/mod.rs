//! A store that applies a change late, and callers that don't wait for it.

use anyhow::{Context, Result};
use s3db::atomic::{AtomicBackend, BatchOp, BatchOutcome};
use s3db::{Backend, Cas, DeleteOutcome, LocalBackend, LocalEngine, LocalParams, SpooledBackend};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::Notify;

/// A store that takes its time: the next change of the key that `slow` has a part of waits for `release` before it is
/// applied.
#[derive(Debug)]
pub struct Slow {
    pub inner: Arc<dyn Backend>,
    slow: Mutex<Option<String>>,
    has_transactions: bool,
    pub entered: Notify,
    pub release: Notify,
}

impl Slow {
    pub fn new(dir: &Path) -> Arc<Self> {
        Slow::with(dir, true)
    }

    /// As S3, which changes one key at a time.
    #[allow(dead_code, reason = "not all the tests that share this need it")]
    pub fn without_transactions(dir: &Path) -> Arc<Self> {
        Slow::with(dir, false)
    }

    fn with(dir: &Path, has_transactions: bool) -> Arc<Self> {
        let params = LocalParams::new(dir.join("data").to_string_lossy().into_owned(), LocalEngine::Redb);
        Arc::new(Slow {
            inner: Arc::new(LocalBackend::new(&params)),
            slow: Mutex::new(None),
            has_transactions,
            entered: Notify::new(),
            release: Notify::new(),
        })
    }

    /// The next change of a key with `part` in it waits, and those after it don't.
    pub fn hold_next(&self, part: &str) {
        *self.slow.lock().unwrap() = Some(part.to_string());
    }

    /// Whether the change to wait hasn't come yet.
    #[allow(dead_code, reason = "not all the tests that share this need it")]
    pub fn is_holding(&self) -> bool {
        self.slow.lock().unwrap().is_some()
    }

    async fn pass(&self, keys: &[&str]) {
        let is_held = {
            let mut slow = self.slow.lock().unwrap();
            let is_held = slow
                .as_ref()
                .is_some_and(|part| keys.iter().any(|key| key.contains(part)));
            if is_held {
                *slow = None;
            }
            is_held
        };
        if is_held {
            self.entered.notify_one();
            self.release.notified().await;
        }
    }

    pub async fn value(&self, key: &str) -> Option<Vec<u8>> {
        let (body, etag) = self.inner.get(key).await.unwrap();
        etag.map(|_| body)
    }
}

#[async_trait::async_trait]
impl Backend for Slow {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    fn as_atomic(&self) -> Option<&dyn AtomicBackend> {
        self.has_transactions.then_some(self as &dyn AtomicBackend)
    }
    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.inner.get(key).await
    }
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        self.pass(&[key]).await;
        self.inner.put_cas(key, body, expected_etag).await
    }
    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        self.pass(&[key]).await;
        self.inner.delete(key).await
    }
    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        self.pass(&keys.iter().map(String::as_str).collect::<Vec<_>>()).await;
        self.inner.delete_many(keys).await
    }
    async fn delete_cas(&self, key: &str, expected_etag: &str) -> Result<Cas> {
        self.pass(&[key]).await;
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
        self.pass(&[key]).await;
        self.inner.put_stream(key, source).await
    }
}

#[async_trait::async_trait]
impl AtomicBackend for Slow {
    async fn commit_batch(&self, ops: Vec<BatchOp>) -> Result<BatchOutcome> {
        self.pass(&ops.iter().map(BatchOp::key).collect::<Vec<_>>()).await;
        let inner = self.inner.as_atomic().context("redb has transactions")?;
        inner.commit_batch(ops).await
    }
}

pub fn spooled(store: &Arc<Slow>, dir: &Path) -> Arc<SpooledBackend> {
    Arc::new(SpooledBackend::new(store.clone(), dir.join("spool")))
}

/// Begins `change` and gives up on it once what it does to a key with `part` in it got to the store.
pub async fn give_up<T: Send + 'static>(store: &Slow, part: &str, change: impl Future<Output = T> + Send + 'static) {
    store.hold_next(part);
    let mut change = tokio::spawn(change);
    tokio::select! {
        () = store.entered.notified() => {}
        _ = &mut change => panic!("it ended without a change of {part:?}"),
    }
    change.abort();
    assert!(change.await.is_err_and(|e| e.is_cancelled()));
}

pub async fn is_waiting(call: impl Future) -> bool {
    tokio::time::timeout(Duration::from_millis(200), call).await.is_err()
}

/// A runtime of one thread, which only goes on with its tasks during a `block_on`.
pub fn undriven() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

/// `call` fails because the store may still apply a change that a shutdown cut off.
pub async fn cut_off<T: std::fmt::Debug>(call: impl Future<Output = Result<T>>) {
    let answer = tokio::time::timeout(Duration::from_secs(60), call).await;
    let refused = answer.expect("it waits for ever").unwrap_err();
    assert_eq!(s3db::ErrorKind::of(&refused), s3db::ErrorKind::Conflict, "{refused:#}");
    assert!(format!("{refused:#}").contains("shut down"), "{refused:#}");
}

/// Begins `change` in a runtime that is shut down once the store has it, also after giving up on it.
pub fn shut_down_with<T: Send + 'static>(
    store: &Slow,
    part: &str,
    is_given_up: bool,
    change: impl Future<Output = Result<T>> + Send + 'static,
) {
    let runtime = undriven();
    if is_given_up {
        runtime.block_on(give_up(store, part, change));
    } else {
        store.hold_next(part);
        runtime.spawn(change);
        runtime.block_on(store.entered.notified());
    }
}
