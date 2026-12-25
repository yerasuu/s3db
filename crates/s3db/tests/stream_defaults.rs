//! A backend that says nothing about streaming compiles with and without the
//! `streaming` feature, and answers for it with an error nobody retries.

use anyhow::Result;
use s3db::ErrorKind;
use s3db::{
    Backend, Cas, CircuitBreakerConfig, DeleteOutcome, NoopMetrics, ResilienceConfig, RetryBackend,
    build_resilient_backend,
};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

#[derive(Debug)]
struct Minimal;

#[async_trait::async_trait]
impl Backend for Minimal {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    async fn get(&self, _key: &str) -> Result<(Vec<u8>, Option<String>)> {
        Ok((b"body".to_vec(), Some("etag".to_string())))
    }
    async fn put_cas(&self, _key: &str, _body: Vec<u8>, _expected_etag: Option<&str>) -> Result<Cas> {
        Ok(Cas::Ok)
    }
    async fn delete(&self, _key: &str) -> Result<DeleteOutcome> {
        Ok(DeleteOutcome::default())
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
}

async fn stream_errors(backend: &dyn Backend, file: &Path) -> [String; 3] {
    let mut received = Vec::new();
    let errors = [
        backend.put_stream("k", file).await,
        backend.get_stream("k", file).await,
        backend.get_stream_to("k", &mut received).await,
    ];
    assert!(received.is_empty());
    errors.map(|result| {
        let error = result.unwrap_err();
        // Retrying can't give the backend a method it doesn't have.
        assert_eq!(ErrorKind::of(&error), ErrorKind::Refused, "{error:#}");
        error.to_string()
    })
}

#[tokio::test]
async fn a_backend_without_streaming_says_so() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("file");
    let retrying = RetryBackend::new(Arc::new(Minimal), 3, Duration::from_millis(1));
    for backend in [&Minimal as &dyn Backend, &retrying] {
        for error in stream_errors(backend, &file).await {
            let expected = if cfg!(feature = "streaming") {
                "is not implemented"
            } else {
                "streaming is disabled"
            };
            assert!(error.starts_with("k: ") && error.contains(expected), "{error}");
        }
    }
    assert!(!file.exists());
}

#[tokio::test]
async fn a_backend_without_conditional_delete_refuses_it() {
    let error = Minimal.delete_cas("k", "etag").await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Refused, "{error:#}");
}

/// Nothing is wrong with the store, so the breaker must stay closed.
#[tokio::test]
async fn a_missing_stream_method_does_not_open_the_breaker() {
    let dir = tempfile::tempdir().unwrap();
    let config = {
        let mut outer = ResilienceConfig::default();
        outer.local_dir = dir.path().join("local");
        outer.circuit_breaker = {
            let mut built = CircuitBreakerConfig::default();
            built.failure_threshold = 1;
            built
        };
        outer
    };
    let backend = build_resilient_backend(Arc::new(Minimal), config, Arc::new(NoopMetrics)).backend;
    stream_errors(backend.as_ref(), &dir.path().join("file")).await;
    backend.get("k").await.expect("reads are still let through");
    let written = backend.put_cas("k", Vec::new(), None).await;
    assert_eq!(written.expect("writes are still let through"), Cas::Ok);
}
