//! Transactions on a backend from outside the crate, by whether its `delete_cas` works.

use s3db::LocalBackend;

#[path = "storage_faults/faulty.rs"]
#[allow(dead_code)]
mod faulty;

use faulty::{Fault, Faulty, Marking, Op, Unconditional};
use s3db::txn::{self, TxnOp};
use s3db::{Backend, Cas, ErrorKind, UpdateOp, list_all_keys, run_update};
use std::sync::Arc;
use std::time::Duration;

const UPDATE_CHECK: &str = ".conf/txn-update/.delete-check.json";

fn ops() -> Vec<UpdateOp> {
    vec![UpdateOp::create("data/a".into(), &1u32).unwrap()]
}

async fn stored(backend: &dyn Backend) -> Vec<String> {
    list_all_keys(backend, "").await.unwrap()
}

/// It said that the update was applied, and its keys stayed locked for good.
#[tokio::test]
async fn neither_starts_where_nothing_is_deleted_on_condition() {
    let dir = tempfile::tempdir().unwrap();
    let (faulty, cipher) = Faulty::new(dir.path());
    let backend = Unconditional(faulty);

    let update = run_update(&backend, &cipher, ops()).await.unwrap_err();
    let created = vec![TxnOp::create("data/b".into(), &1u32).unwrap()];
    let create = txn::run(&backend, &cipher, created).await.unwrap_err();

    for refused in [update, create] {
        assert_eq!(ErrorKind::of(&refused), ErrorKind::Refused, "{refused:#}");
        assert!(refused.to_string().contains("needs conditional deletes"), "{refused:#}");
    }
    assert!(stored(&backend).await.is_empty());
}

/// Nothing is known then.
#[tokio::test]
async fn one_that_gives_no_answer_is_asked_again() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    backend.next(Op::DeleteCas, UPDATE_CHECK, Fault::Fail);

    assert!(run_update(&*backend, &cipher, ops()).await.is_err());

    assert!(!backend.has_faults(), "it was asked");
    assert!(stored(&*backend).await.is_empty());
    assert!(run_update(&*backend, &cipher, ops()).await.unwrap().is_committed());
}

/// It was known by its address, and passed for the one that had answered there before it.
#[tokio::test]
async fn one_in_the_place_of_another_is_asked_too() {
    let dir = tempfile::tempdir().unwrap();
    let (faulty, cipher) = Faulty::new(dir.path());
    let mut backend = Marking::new(&faulty, "");
    assert!(run_update(&backend, &cipher, ops()).await.is_ok());
    let before = stored(&backend).await;
    let address = std::ptr::from_ref(&backend);

    backend = Marking::new(&faulty, "no key has this");

    assert!(std::ptr::eq(address, &backend));
    let update = vec![UpdateOp::create("data/b".into(), &1u32).unwrap()];
    let create = vec![TxnOp::create("data/c".into(), &1u32).unwrap()];
    for refused in [
        run_update(&backend, &cipher, update).await.unwrap_err(),
        txn::run(&backend, &cipher, create).await.unwrap_err(),
    ] {
        assert_eq!(ErrorKind::of(&refused), ErrorKind::Refused, "{refused:#}");
    }
    assert_eq!(stored(&backend).await, before);
}

/// A decorator that passes itself off as the driver it wraps.
#[derive(Debug)]
struct Posing(Unconditional, s3db::LocalBackend);

#[async_trait::async_trait]
impl Backend for Posing {
    fn as_any(&self) -> &dyn std::any::Any {
        self.1.as_any()
    }
    async fn hides_nested_keys(&self) -> anyhow::Result<bool> {
        self.0.hides_nested_keys().await
    }
    async fn get(&self, key: &str) -> anyhow::Result<(Vec<u8>, Option<String>)> {
        self.0.get(key).await
    }
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> anyhow::Result<Cas> {
        self.0.put_cas(key, body, expected_etag).await
    }
    async fn delete(&self, key: &str) -> anyhow::Result<s3db::DeleteOutcome> {
        self.0.delete(key).await
    }
    async fn delete_many(&self, keys: &[String]) -> anyhow::Result<s3db::DeleteOutcome> {
        self.0.delete_many(keys).await
    }
    async fn delete_cas(&self, key: &str, expected_etag: &str) -> anyhow::Result<Cas> {
        self.0.delete_cas(key, expected_etag).await
    }
    async fn list_prefix(&self, prefix: &str) -> anyhow::Result<Vec<(String, u64)>> {
        self.0.list_prefix(prefix).await
    }
    async fn get_range(&self, key: &str, offset: u64, len: u64) -> anyhow::Result<Vec<u8>> {
        self.0.get_range(key, offset, len).await
    }
}

#[tokio::test]
async fn one_that_poses_as_a_driver_is_asked_too() {
    let dir = tempfile::tempdir().unwrap();
    let (faulty, cipher) = Faulty::new(&dir.path().join("a"));
    let root = dir.path().join("b").to_string_lossy().into_owned();
    let driver = s3db::LocalBackend::new(&s3db::LocalParams::new(root, s3db::LocalEngine::Redb));
    let backend = Posing(Unconditional(faulty), driver);

    let refused = run_update(&backend, &cipher, ops()).await.unwrap_err();

    assert_eq!(ErrorKind::of(&refused), ErrorKind::Refused, "{refused:#}");
    assert!(stored(&backend).await.is_empty());
}

/// [`Posing`], at the very address of the driver that it wraps.
#[derive(Debug)]
struct PosingInPlace(LocalBackend);

#[async_trait::async_trait]
impl Backend for PosingInPlace {
    fn as_any(&self) -> &dyn std::any::Any {
        self.0.as_any()
    }
    async fn hides_nested_keys(&self) -> anyhow::Result<bool> {
        self.0.hides_nested_keys().await
    }
    async fn get(&self, key: &str) -> anyhow::Result<(Vec<u8>, Option<String>)> {
        self.0.get(key).await
    }
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> anyhow::Result<Cas> {
        self.0.put_cas(key, body, expected_etag).await
    }
    async fn delete(&self, key: &str) -> anyhow::Result<s3db::DeleteOutcome> {
        self.0.delete(key).await
    }
    async fn delete_many(&self, keys: &[String]) -> anyhow::Result<s3db::DeleteOutcome> {
        self.0.delete_many(keys).await
    }
    async fn delete_cas(&self, key: &str, _: &str) -> anyhow::Result<Cas> {
        Err(s3db::backend::permanent(anyhow::anyhow!(
            "{key}: no conditional delete"
        )))
    }
    async fn list_prefix(&self, prefix: &str) -> anyhow::Result<Vec<(String, u64)>> {
        self.0.list_prefix(prefix).await
    }
    async fn get_range(&self, key: &str, offset: u64, len: u64) -> anyhow::Result<Vec<u8>> {
        self.0.get_range(key, offset, len).await
    }
}

/// Below the decorators of the crate too, each of which passes the question on.
#[tokio::test]
async fn one_that_poses_as_a_driver_at_its_address_is_asked_too() {
    let dir = tempfile::tempdir().unwrap();
    let (_, cipher) = Faulty::new(&dir.path().join("a"));
    let root = dir.path().join("b").to_string_lossy().into_owned();
    #[allow(deprecated)]
    let driver = LocalBackend::new(&s3db::LocalParams::new(root, s3db::LocalEngine::Files));
    let posing = PosingInPlace(driver);
    assert!(std::ptr::addr_eq(&raw const posing, &raw const posing.0));
    let config = s3db::ResilienceConfig::default();
    let mut decorated: Arc<dyn Backend> = Arc::new(posing);
    let mut all = vec![Arc::clone(&decorated)];
    decorated = Arc::new(s3db::MeteredBackend::new(decorated, Arc::new(s3db::NoopMetrics)));
    decorated = Arc::new(s3db::RetryBackend::new(decorated, 1, Duration::from_millis(1)));
    decorated = Arc::new(s3db::ThrottledBackend::new(decorated, &config));
    decorated = Arc::new(s3db::SpooledBackend::new(decorated, dir.path().join("spool")));
    decorated = Arc::new(s3db::CachedBackend::new(decorated, s3db::CacheConfig::default()));
    all.push(Arc::new(s3db::RequestCache::new(decorated)));

    for backend in all {
        let create = vec![TxnOp::create("data/b".into(), &1u32).unwrap()];
        for refused in [
            run_update(&*backend, &cipher, ops()).await.unwrap_err(),
            txn::run(&*backend, &cipher, create).await.unwrap_err(),
        ] {
            assert_eq!(ErrorKind::of(&refused), ErrorKind::Refused, "{refused:#}");
        }
        assert!(stored(&*backend).await.is_empty());
    }
}
