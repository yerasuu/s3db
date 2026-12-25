//! A key rotation has to find the spool under whatever wraps it: a write set aside in a
//! hidden one is lost with the key it was sealed under.

use anyhow::Result;
use s3db::key_rotation::{KeyRing, forget_key, get_or_create_keyring, reencrypt, rotate, scan_key_usage};
use s3db::{
    Backend, CacheConfig, CachedBackend, Cas, Cipher, CompressionStrategy, DeleteOutcome, LocalBackend, LocalEngine,
    LocalParams, MeteredBackend, NoopMetrics, RequestCache, ResilienceConfig, RetryBackend, SpooledBackend,
    ThrottledBackend, build_resilient_backend,
};
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

const NO_LIMIT: u64 = u64::MAX;
const KEY: &str = "notes/a.json";

/// An application's own backend: over a driver, or over the whole stack.
#[derive(Debug)]
struct Own {
    inner: Arc<dyn Backend>,
}

impl Own {
    fn new(inner: Arc<dyn Backend>) -> Arc<Self> {
        Arc::new(Own { inner })
    }
}

#[async_trait::async_trait]
impl Backend for Own {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    fn as_spool(&self) -> Option<&SpooledBackend> {
        self.inner.as_spool()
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
        self.inner.delete_cas(key, expected_etag).await
    }
    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        self.inner.list_prefix(prefix).await
    }
    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.inner.get_range(key, offset, len).await
    }
}

fn local(dir: &Path) -> Arc<dyn Backend> {
    Arc::new(LocalBackend::new(&LocalParams::new(
        dir.join("bucket").to_string_lossy().into_owned(),
        LocalEngine::Redb,
    )))
}

/// A store whose key was rotated, with the ring, the retired key's id and its cipher.
async fn rotated(dir: &Path) -> (Arc<Own>, KeyRing, String, Cipher) {
    let store = Own::new(local(dir));
    let mut ring = get_or_create_keyring(store.as_ref(), "p1", &HashMap::new())
        .await
        .unwrap();
    let old = ring.active_key_id().to_string();
    let old_cipher = ring.active_only().clone();
    rotate(store.as_ref(), &mut ring, "p2").await.unwrap();
    (store, ring, old, old_cipher)
}

fn sealed(cipher: &Cipher) -> Vec<u8> {
    cipher.seal(KEY, b"v", CompressionStrategy::None).unwrap()
}

#[tokio::test]
async fn a_decorator_of_the_application_shows_the_spool_under_it() {
    let dir = tempfile::tempdir().unwrap();
    let (store, ring, old, old_cipher) = rotated(dir.path()).await;
    let config = ResilienceConfig::default().with_local_dir(dir.path().into());
    let backend = Own::new(build_resilient_backend(store, config, Arc::new(NoopMetrics)).backend);
    let body = base64::Engine::encode(&base64::engine::general_purpose::STANDARD, sealed(&old_cipher));
    let write = serde_json::json!({ "key": KEY, "expected_etag": null, "body": body });
    let file = dir.path().join("spool/rejected/0a.json");
    std::fs::create_dir_all(file.parent().unwrap()).unwrap();
    std::fs::write(&file, write.to_string()).unwrap();

    let usage = scan_key_usage(backend.as_ref(), &ring, &old, "").await.unwrap();
    assert_eq!(usage.set_aside_under_this_key, [file]);
    assert!(forget_key(backend.as_ref(), &ring, &old).await.is_err());
    let report = reencrypt(backend.as_ref(), &ring, NO_LIMIT).await.unwrap();
    assert_eq!(report.set_aside_rewritten, 1);
    forget_key(backend.as_ref(), &ring, &old).await.unwrap();
}

#[tokio::test]
async fn every_layer_of_this_crate_shows_the_spool_under_it() {
    let dir = tempfile::tempdir().unwrap();
    let store = local(dir.path());
    assert!(store.as_spool().is_none());
    let config = ResilienceConfig::default();
    let over = |inner: Arc<dyn Backend>| -> [Arc<dyn Backend>; 5] {
        [
            Arc::new(MeteredBackend::new(inner.clone(), Arc::new(NoopMetrics))),
            Arc::new(RetryBackend::new(inner.clone(), 0, Duration::ZERO)),
            Arc::new(ThrottledBackend::new(inner.clone(), &config)),
            Arc::new(CachedBackend::new(inner.clone(), CacheConfig::default())),
            Arc::new(RequestCache::new(inner)),
        ]
    };
    for layer in over(store.clone()) {
        assert!(layer.as_spool().is_none(), "{layer:?}");
    }
    let spool = Arc::new(SpooledBackend::new(store, dir.path().join("spool")));
    for layer in over(spool.clone()) {
        let shown = layer.as_spool().unwrap_or_else(|| panic!("{layer:?}"));
        assert!(std::ptr::eq(shown, spool.as_ref()), "{layer:?}");
    }
}
