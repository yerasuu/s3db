//! `Backend::get_stream_to` through the decorators: straight from the driver,
//! counted as a download, and never at the price of the other reads.
#![cfg(feature = "streaming")]

use anyhow::{Result, bail};
use s3db::{
    Backend, CacheConfig, CachedBackend, Cas, CircuitBreakerConfig, DeleteOutcome, InMemoryMetrics, ResilienceConfig,
    RetryBackend, ThrottledBackend, build_resilient_backend,
};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWrite};

const BODY: &[u8] = b"sealed bytes";

/// Counts which way each download was asked for.
#[derive(Debug, Default)]
struct Driver {
    to_file: AtomicUsize,
    to_writer: AtomicUsize,
    failing: AtomicBool,
}

impl Driver {
    fn downloads(&self) -> (usize, usize) {
        (
            self.to_writer.load(Ordering::SeqCst),
            self.to_file.load(Ordering::SeqCst),
        )
    }

    fn check(&self) -> Result<()> {
        if self.failing.load(Ordering::SeqCst) {
            bail!("simulated outage");
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl Backend for Driver {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    async fn get(&self, _key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.check()?;
        Ok((BODY.to_vec(), Some("etag".to_string())))
    }
    async fn put_cas(&self, _key: &str, _body: Vec<u8>, _expected_etag: Option<&str>) -> Result<Cas> {
        Ok(Cas::Ok)
    }
    async fn delete(&self, _key: &str) -> Result<DeleteOutcome> {
        Ok(DeleteOutcome::default())
    }
    async fn delete_cas(&self, _key: &str, _etag: &str) -> Result<Cas> {
        Ok(Cas::Conflict)
    }
    async fn delete_many(&self, _keys: &[String]) -> Result<DeleteOutcome> {
        Ok(DeleteOutcome::default())
    }
    async fn list_prefix(&self, _prefix: &str) -> Result<Vec<(String, u64)>> {
        Ok(Vec::new())
    }
    async fn get_range(&self, _key: &str, _offset: u64, _len: u64) -> Result<Vec<u8>> {
        Ok(Vec::new())
    }
    async fn put_stream(&self, _key: &str, _source: &Path) -> Result<()> {
        Ok(())
    }
    async fn get_stream(&self, _key: &str, dest: &Path) -> Result<()> {
        self.to_file.fetch_add(1, Ordering::SeqCst);
        self.check()?;
        tokio::fs::write(dest, BODY).await?;
        Ok(())
    }
    async fn get_stream_to(&self, _key: &str, dest: &mut (dyn AsyncWrite + Send + Unpin)) -> Result<()> {
        use tokio::io::AsyncWriteExt;
        self.to_writer.fetch_add(1, Ordering::SeqCst);
        self.check()?;
        dest.write_all(BODY).await?;
        dest.flush().await?;
        Ok(())
    }
}

/// A consumer that has gone away.
struct Gone;

impl AsyncWrite for Gone {
    fn poll_write(self: Pin<&mut Self>, _cx: &mut Context<'_>, _buf: &[u8]) -> Poll<std::io::Result<usize>> {
        Poll::Ready(Err(std::io::ErrorKind::BrokenPipe.into()))
    }
    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }
    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

fn config(local_dir: PathBuf) -> ResilienceConfig {
    {
        let mut outer = ResilienceConfig::default();
        outer.local_dir = local_dir;
        outer.max_concurrent_get = 2;
        outer.circuit_breaker = {
            let mut built = CircuitBreakerConfig::default();
            built.failure_threshold = 2;
            built.open_duration = Duration::from_millis(200);
            built
        };
        outer
    }
}

async fn download(backend: &dyn Backend) -> Result<Vec<u8>> {
    let mut received = Vec::new();
    tokio::time::timeout(Duration::from_secs(20), backend.get_stream_to("k", &mut received)).await??;
    Ok(received)
}

/// Starts a download whose consumer reads nothing, and returns once it is
/// stuck on it: the writer holds one byte of the body.
async fn stall(backend: &Arc<dyn Backend>) -> (tokio::task::JoinHandle<Result<()>>, tokio::io::DuplexStream) {
    let (mut writer, mut reader) = tokio::io::duplex(1);
    let backend = Arc::clone(backend);
    let task = tokio::spawn(async move { backend.get_stream_to("k", &mut writer).await });
    reader.read_exact(&mut [0]).await.unwrap();
    (task, reader)
}

#[tokio::test]
async fn each_decorator_hands_the_writer_to_the_driver() {
    let driver = Arc::new(Driver::default());
    let inner: Arc<dyn Backend> = driver.clone();
    let decorators: [Arc<dyn Backend>; 3] = [
        Arc::new(CachedBackend::new(inner.clone(), CacheConfig::default())),
        Arc::new(RetryBackend::new(inner.clone(), 3, Duration::from_millis(1))),
        Arc::new(ThrottledBackend::new(inner.clone(), &ResilienceConfig::default())),
    ];
    for (n, backend) in decorators.iter().enumerate() {
        assert_eq!(download(backend.as_ref()).await.unwrap(), BODY);
        assert_eq!(driver.downloads(), (n + 1, 0), "{backend:?}");
    }
}

#[tokio::test]
async fn the_composed_stack_counts_a_download_without_a_copy() {
    let dir = tempfile::tempdir().unwrap();
    let driver = Arc::new(Driver::default());
    let metrics = Arc::new(InMemoryMetrics::default());
    let backend = build_resilient_backend(driver.clone(), config(dir.path().into()), metrics.clone()).backend;

    assert_eq!(download(backend.as_ref()).await.unwrap(), BODY);
    assert_eq!(driver.downloads(), (1, 0));
    assert_eq!(metrics.counter_value("s3db_backend_get_stream_total"), Some(1));
    assert_eq!(metrics.counter_value("s3db_backend_get_stream_errors_total"), None);

    driver.failing.store(true, Ordering::SeqCst);
    assert!(download(backend.as_ref()).await.is_err());
    assert_eq!(metrics.counter_value("s3db_backend_get_stream_total"), Some(2));
    assert_eq!(metrics.counter_value("s3db_backend_get_stream_errors_total"), Some(1));
}

/// Nothing is wrong with the backend when the consumer's writer fails: it must
/// neither be counted as a failed download nor open the breaker on reads.
#[tokio::test]
async fn a_failing_writer_is_not_a_backend_failure() {
    let dir = tempfile::tempdir().unwrap();
    let driver = Arc::new(Driver::default());
    let metrics = Arc::new(InMemoryMetrics::default());
    let backend = build_resilient_backend(driver.clone(), config(dir.path().into()), metrics.clone()).backend;

    for _ in 0..4 {
        assert!(backend.get_stream_to("k", &mut Gone).await.is_err());
    }
    assert_eq!(driver.downloads(), (4, 0));
    assert_eq!(metrics.counter_value("s3db_backend_get_stream_errors_total"), None);
    backend.get("other").await.expect("reads are still let through");
}

/// Consumers that stop reading get at most half the read permits: the next
/// download is copied through a file, as before, and other reads go on.
#[tokio::test]
async fn stalled_consumers_do_not_starve_the_read_lane() {
    let driver = Arc::new(Driver::default());
    let backend: Arc<dyn Backend> = Arc::new(ThrottledBackend::new(driver.clone(), &config("unused".into())));

    let (stalled, reader) = stall(&backend).await;
    assert_eq!(download(backend.as_ref()).await.unwrap(), BODY);
    assert_eq!(driver.downloads(), (1, 1));
    backend.get("other").await.unwrap();

    // Cancelling frees the slot.
    stalled.abort();
    assert!(stalled.await.unwrap_err().is_cancelled());
    drop(reader);
    assert_eq!(download(backend.as_ref()).await.unwrap(), BODY);
    assert_eq!(driver.downloads(), (2, 1));
}

/// With a single read permit there is none to spare for a consumer's pace.
#[tokio::test]
async fn a_single_read_permit_is_never_held_at_a_consumers_pace() {
    let driver = Arc::new(Driver::default());
    let config = {
        let mut built = ResilienceConfig::default();
        built.max_concurrent_get = 1;
        built
    };
    let backend = ThrottledBackend::new(driver.clone(), &config);
    assert_eq!(download(&backend).await.unwrap(), BODY);
    assert_eq!(driver.downloads(), (0, 1));
}

/// The half-open breaker lets one trial through and rejects everything else
/// until it ends, so the trial must not wait on a consumer.
#[tokio::test]
async fn an_open_breaker_is_not_tried_at_a_consumers_pace() {
    let driver = Arc::new(Driver::default());
    let backend: Arc<dyn Backend> = Arc::new(ThrottledBackend::new(driver.clone(), &config("unused".into())));
    driver.failing.store(true, Ordering::SeqCst);
    assert!(download(backend.as_ref()).await.is_err());
    assert!(download(backend.as_ref()).await.is_err());
    let err = download(backend.as_ref()).await.unwrap_err();
    assert!(err.to_string().contains("circuit breaker open"), "{err}");

    driver.failing.store(false, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let (mut writer, mut reader) = tokio::io::duplex(1);
    let trial = tokio::spawn({
        let backend = Arc::clone(&backend);
        async move { backend.get_stream_to("k", &mut writer).await }
    });
    reader.read_exact(&mut [0]).await.unwrap();
    backend
        .get("other")
        .await
        .expect("the trial is over once the object is fetched");
    let mut rest = Vec::new();
    reader.read_to_end(&mut rest).await.unwrap();
    trial.await.unwrap().unwrap();
}
