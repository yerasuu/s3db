//! `ThrottledBackend`'s circuit breaker and permits through the public
//! surface: what trips a lane, and what gets it working again.

use anyhow::{Result, bail};
use s3db::{Backend, Cas, CircuitBreakerConfig, DeleteOutcome, ResilienceConfig, ThrottledBackend};
#[cfg(feature = "streaming")]
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};
use std::time::Duration;

const HEALTHY: u8 = 0;
const FAILING: u8 = 1;
const HANGING: u8 = 2;

/// Answers according to `mode`, which a test flips to simulate an outage.
#[derive(Debug, Default)]
struct Moody {
    mode: AtomicU8,
}

impl Moody {
    fn set(&self, mode: u8) {
        self.mode.store(mode, Ordering::SeqCst);
    }

    async fn answer<T>(&self, value: T) -> Result<T> {
        match self.mode.load(Ordering::SeqCst) {
            FAILING => bail!("simulated outage"),
            HANGING => std::future::pending().await,
            _ => Ok(value),
        }
    }
}

#[async_trait::async_trait]
impl Backend for Moody {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    async fn get(&self, _key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.answer((b"v".to_vec(), Some("etag".to_string()))).await
    }
    async fn put_cas(&self, _key: &str, _body: Vec<u8>, _expected_etag: Option<&str>) -> Result<Cas> {
        self.answer(Cas::Ok).await
    }
    async fn delete(&self, _key: &str) -> Result<DeleteOutcome> {
        self.answer(DeleteOutcome::default()).await
    }
    async fn delete_many(&self, _keys: &[String]) -> Result<DeleteOutcome> {
        self.answer(DeleteOutcome::default()).await
    }
    async fn list_prefix(&self, _prefix: &str) -> Result<Vec<(String, u64)>> {
        self.answer(Vec::new()).await
    }
    async fn get_range(&self, _key: &str, _offset: u64, _len: u64) -> Result<Vec<u8>> {
        self.answer(Vec::new()).await
    }
    #[cfg(feature = "streaming")]
    async fn put_stream(&self, _key: &str, _source: &Path) -> Result<()> {
        self.answer(()).await
    }
    #[cfg(feature = "streaming")]
    async fn get_stream(&self, _key: &str, _dest: &Path) -> Result<()> {
        self.answer(()).await
    }
}

const OPEN_FOR: Duration = Duration::from_millis(300);

fn config() -> ResilienceConfig {
    ResilienceConfig {
        circuit_breaker: CircuitBreakerConfig {
            failure_threshold: 2,
            open_duration: OPEN_FOR,
        },
        ..ResilienceConfig::default()
    }
}

/// The trial call's future is dropped before it finishes (a caller's timeout,
/// a disconnected client): the lane must still get another trial later.
#[tokio::test]
async fn a_cancelled_trial_does_not_leave_the_breaker_open_for_good() {
    let inner = Arc::new(Moody::default());
    let throttled = ThrottledBackend::new(inner.clone(), &config());
    inner.set(FAILING);
    for _ in 0..2 {
        assert!(throttled.get("k").await.is_err());
    }
    tokio::time::sleep(OPEN_FOR + Duration::from_millis(100)).await;

    inner.set(HANGING);
    let trial = tokio::time::timeout(Duration::from_millis(20), throttled.get("k")).await;
    assert!(
        trial.is_err(),
        "the trial must have been let through and then cancelled"
    );

    inner.set(HEALTHY);
    let err = throttled.get("k").await.unwrap_err();
    assert!(err.to_string().contains("circuit breaker open"), "{err}");
    tokio::time::sleep(OPEN_FOR + Duration::from_millis(100)).await;
    throttled.get("k").await.expect("the backend recovered");
    throttled
        .get("k")
        .await
        .expect("the successful trial closed the breaker");
}
