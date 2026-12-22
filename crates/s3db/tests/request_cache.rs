//! `RequestCache` must never serve a body its owner has since overwritten.
#![cfg(feature = "streaming")]
#![allow(deprecated)]

use s3db::{Backend, LocalBackend, LocalEngine, LocalParams, RequestCache};
use std::sync::Arc;

#[tokio::test]
async fn put_stream_invalidates_the_cached_body() {
    let dir = tempfile::tempdir().unwrap();
    let inner = LocalBackend::new(&LocalParams {
        bucket: dir.path().join("bucket").to_string_lossy().into_owned(),
        engine: LocalEngine::Files,
    });
    let cache = RequestCache::new(Arc::new(inner));
    cache.put_cas("k", b"old".to_vec(), None).await.unwrap();
    assert_eq!(cache.get("k").await.unwrap().0, b"old");

    let source = dir.path().join("source");
    std::fs::write(&source, b"new").unwrap();
    cache.put_stream("k", &source).await.unwrap();

    assert_eq!(cache.get("k").await.unwrap().0, b"new");
}
