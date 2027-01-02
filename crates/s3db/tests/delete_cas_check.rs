//! What a backend from outside the crate remembers of its `delete_cas` having worked, by how often transactions ask.

use s3db::LocalBackend;

#[path = "storage_faults/faulty.rs"]
#[allow(dead_code)]
mod faulty;

use faulty::{Fault, Faulty, Op};
use s3db::backend::{DeleteCasCheck, permanent};
use s3db::txn::{self, TxnOp};
use s3db::{Backend, Cas, Cipher, DeleteOutcome, ErrorKind, UpdateOp, run_update};
use std::any::Any;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

const ANY_CHECK: &str = ".conf/txn*";

/// What the types below have in common. They give the rest as methods of their own.
macro_rules! backend {
    ($type:ty) => {
        #[async_trait::async_trait]
        impl Backend for $type {
            fn as_any(&self) -> &dyn Any {
                self.posed()
            }
            fn delete_cas_check(&self) -> Option<&DeleteCasCheck> {
                self.check()
            }
            async fn delete_cas(&self, key: &str, expected_etag: &str) -> anyhow::Result<Cas> {
                self.delete_if(key, expected_etag).await
            }
            async fn hides_nested_keys(&self) -> anyhow::Result<bool> {
                self.store().hides_nested_keys().await
            }
            async fn get(&self, key: &str) -> anyhow::Result<(Vec<u8>, Option<String>)> {
                self.store().get(key).await
            }
            async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> anyhow::Result<Cas> {
                self.store().put_cas(key, body, expected_etag).await
            }
            async fn delete(&self, key: &str) -> anyhow::Result<DeleteOutcome> {
                self.store().delete(key).await
            }
            async fn delete_many(&self, keys: &[String]) -> anyhow::Result<DeleteOutcome> {
                self.store().delete_many(keys).await
            }
            async fn list_prefix(&self, prefix: &str) -> anyhow::Result<Vec<(String, u64)>> {
                self.store().list_prefix(prefix).await
            }
            async fn get_range(&self, key: &str, offset: u64, len: u64) -> anyhow::Result<Vec<u8>> {
                self.store().get_range(key, offset, len).await
            }
        }
    };
}

fn refusal(key: &str) -> anyhow::Error {
    permanent(anyhow::anyhow!("{key}: no conditional delete"))
}

#[derive(Debug)]
struct Driver {
    store: Arc<Faulty>,
    refuses: AtomicBool,
    /// How often a transaction asked.
    asked: AtomicUsize,
    check: Option<DeleteCasCheck>,
}

impl Driver {
    fn new(store: &Arc<Faulty>, check: Option<DeleteCasCheck>) -> Self {
        Driver {
            store: Arc::clone(store),
            refuses: AtomicBool::new(false),
            asked: AtomicUsize::new(0),
            check,
        }
    }
    fn remembering(store: &Arc<Faulty>) -> Self {
        Self::new(store, Some(DeleteCasCheck::default()))
    }
    fn asked(&self) -> usize {
        self.asked.load(Ordering::Relaxed)
    }
    fn posed(&self) -> &dyn Any {
        self
    }
    fn store(&self) -> &Faulty {
        &self.store
    }
    fn check(&self) -> Option<&DeleteCasCheck> {
        self.check.as_ref()
    }
    async fn delete_if(&self, key: &str, expected_etag: &str) -> anyhow::Result<Cas> {
        if key.ends_with("/.delete-check.json") {
            self.asked.fetch_add(1, Ordering::Relaxed);
        }
        if self.refuses.load(Ordering::Relaxed) {
            // So that a fault can come before the refusal. Nothing has that etag, so nothing is deleted.
            let _ = self.store.delete_cas(key, "none").await?;
            return Err(refusal(key));
        }
        self.store.delete_cas(key, expected_etag).await
    }
}
backend!(Driver);

/// A decorator that gives the state of what it wraps, which it mustn't.
#[derive(Debug)]
struct Forwarding {
    inner: Arc<Driver>,
    refuses: bool,
}

impl Forwarding {
    fn posed(&self) -> &dyn Any {
        self.inner.as_any()
    }
    fn store(&self) -> &Driver {
        &self.inner
    }
    fn check(&self) -> Option<&DeleteCasCheck> {
        self.inner.delete_cas_check()
    }
    async fn delete_if(&self, key: &str, expected_etag: &str) -> anyhow::Result<Cas> {
        if self.refuses {
            return Err(refusal(key));
        }
        self.inner.delete_cas(key, expected_etag).await
    }
}
backend!(Forwarding);

/// As [`Forwarding`], at the address of what it wraps. Always refuses.
#[derive(Debug)]
struct InPlace(Driver);

impl InPlace {
    fn posed(&self) -> &dyn Any {
        &self.0
    }
    fn store(&self) -> &Driver {
        &self.0
    }
    fn check(&self) -> Option<&DeleteCasCheck> {
        self.0.delete_cas_check()
    }
    async fn delete_if(&self, key: &str, _: &str) -> anyhow::Result<Cas> {
        Err(refusal(key))
    }
}
backend!(InPlace);

async fn update(backend: &dyn Backend, cipher: &Cipher, key: &str) -> anyhow::Result<()> {
    let ops = vec![UpdateOp::create(key.into(), &1u32).unwrap()];
    run_update(backend, cipher, ops)
        .await
        .map(|outcome| assert!(outcome.is_committed()))
}

async fn create(backend: &dyn Backend, cipher: &Cipher, key: &str) -> anyhow::Result<()> {
    let ops = vec![TxnOp::create(key.into(), &1u32).unwrap()];
    txn::run(backend, cipher, ops).await.map(|cas| assert_eq!(cas, Cas::Ok))
}

async fn assert_refused(backend: &dyn Backend, cipher: &Cipher) {
    for refused in [
        update(backend, cipher, "data/refused").await.unwrap_err(),
        create(backend, cipher, "data/refused").await.unwrap_err(),
    ] {
        assert_eq!(ErrorKind::of(&refused), ErrorKind::Refused, "{refused:#}");
    }
    assert!(backend.get("data/refused").await.unwrap().1.is_none());
}

#[tokio::test]
async fn one_that_remembers_is_asked_once() {
    let dir = tempfile::tempdir().unwrap();
    let (store, cipher) = Faulty::new(dir.path());
    let remembering = Driver::remembering(&store);
    let plain = Driver::new(&store, None);

    for (backend, name) in [(&remembering, "a"), (&plain, "b")] {
        update(backend, &cipher, &format!("data/{name}1")).await.unwrap();
        create(backend, &cipher, &format!("data/{name}2")).await.unwrap();
        update(backend, &cipher, &format!("data/{name}3")).await.unwrap();
    }

    assert_eq!(remembering.asked(), 1);
    assert_eq!(plain.asked(), 3);
}

/// With the decorators of the crate around it or without them, it is the same backend.
#[tokio::test]
async fn it_is_remembered_below_the_decorators_of_the_crate() {
    let dir = tempfile::tempdir().unwrap();
    let (store, cipher) = Faulty::new(&dir.path().join("store"));
    let driver = Arc::new(Driver::remembering(&store));
    let config = s3db::ResilienceConfig::default();
    let mut decorated: Arc<dyn Backend> = driver.clone();
    decorated = Arc::new(s3db::MeteredBackend::new(decorated, Arc::new(s3db::NoopMetrics)));
    decorated = Arc::new(s3db::RetryBackend::new(decorated, 1, Duration::from_millis(1)));
    decorated = Arc::new(s3db::ThrottledBackend::new(decorated, &config));
    decorated = Arc::new(s3db::SpooledBackend::new(decorated, dir.path().join("spool")));
    decorated = Arc::new(s3db::CachedBackend::new(decorated, s3db::CacheConfig::default()));
    decorated = Arc::new(s3db::RequestCache::new(decorated));

    update(&*decorated, &cipher, "data/a").await.unwrap();
    create(&*decorated, &cipher, "data/b").await.unwrap();
    update(&*driver, &cipher, "data/c").await.unwrap();

    assert_eq!(driver.asked(), 1);
}

#[tokio::test]
async fn only_an_answer_is_remembered() {
    let dir = tempfile::tempdir().unwrap();
    let (store, cipher) = Faulty::new(dir.path());
    let backend = Driver::remembering(&store);

    store.next(Op::DeleteCas, ANY_CHECK, Fault::Fail);
    assert!(update(&backend, &cipher, "data/a").await.is_err());
    backend.refuses.store(true, Ordering::Relaxed);
    assert_refused(&backend, &cipher).await;
    assert_eq!(backend.asked(), 3);

    backend.refuses.store(false, Ordering::Relaxed);
    update(&backend, &cipher, "data/a").await.unwrap();
    update(&backend, &cipher, "data/b").await.unwrap();
    assert_eq!(backend.asked(), 4);
}

fn retrying(driver: &Arc<Driver>) -> s3db::RetryBackend {
    s3db::RetryBackend::new(driver.clone(), 2, Duration::from_millis(1))
}

/// `RetryBackend` took the key for deleted then, since it isn't there. The transaction started, said that it was applied
/// and left its keys locked.
#[tokio::test]
async fn a_refusal_after_a_retry_is_a_refusal() {
    for remembers in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let (store, cipher) = Faulty::new(dir.path());
        let driver = Arc::new(Driver::new(&store, remembers.then(DeleteCasCheck::default)));
        driver.refuses.store(true, Ordering::Relaxed);
        let retrying = retrying(&driver);

        store.next(Op::DeleteCas, ANY_CHECK, Fault::Fail);
        let updated = update(&retrying, &cipher, "data/a").await;
        assert_eq!(driver.asked(), 2, "it was asked again after the failure");
        store.next(Op::DeleteCas, ANY_CHECK, Fault::Fail);
        let created = create(&retrying, &cipher, "data/b").await;
        assert_eq!(driver.asked(), 4, "it was asked again after the failure");

        let stored = s3db::list_all_keys(&*store, "").await.unwrap();
        assert!(stored.is_empty(), "{updated:?} {created:?} {stored:?}");
        for refused in [updated.unwrap_err(), created.unwrap_err()] {
            assert_eq!(ErrorKind::of(&refused), ErrorKind::Refused, "{refused:#}");
        }
        assert_refused(&retrying, &cipher).await;
        assert_refused(&*driver, &cipher).await;
    }
}

/// One whose deletes work isn't turned down for having failed once, and its answer is remembered.
#[tokio::test]
async fn an_answer_after_a_retry_is_an_answer() {
    let dir = tempfile::tempdir().unwrap();
    let (store, cipher) = Faulty::new(dir.path());
    let driver = Arc::new(Driver::remembering(&store));
    let retrying = retrying(&driver);

    store.next(Op::DeleteCas, ANY_CHECK, Fault::Fail);
    update(&retrying, &cipher, "data/a").await.unwrap();
    create(&retrying, &cipher, "data/b").await.unwrap();

    assert_eq!(driver.asked(), 2);
}

/// It asks the same before it starts, and could never have been completed.
#[tokio::test]
async fn a_rebalance_is_refused_after_a_retry_too() {
    let dir = tempfile::tempdir().unwrap();
    let (store, cipher) = Faulty::new(dir.path());
    let driver = Arc::new(Driver::new(&store, None));
    driver.refuses.store(true, Ordering::Relaxed);
    let index = s3db::ShardedIndex::new("sharded", "email", s3db::Segment::Base64);

    store.next(Op::DeleteCas, "sharded/*", Fault::Fail);
    let refused = index.begin_rebalance(&retrying(&driver), &cipher).await.unwrap_err();

    assert!(!store.has_faults());
    assert_eq!(ErrorKind::of(&refused), ErrorKind::Refused, "{refused:#}");
}

/// The next one at the same address has a state of its own.
#[tokio::test]
async fn it_goes_with_the_backend() {
    let dir = tempfile::tempdir().unwrap();
    let (store, cipher) = Faulty::new(dir.path());
    let mut backend = Driver::remembering(&store);
    update(&backend, &cipher, "data/a").await.unwrap();
    let address = std::ptr::from_ref(&backend);

    backend = Driver::remembering(&store);
    backend.refuses.store(true, Ordering::Relaxed);

    assert!(std::ptr::eq(address, &backend));
    assert_refused(&backend, &cipher).await;
}

/// Also when another decorator of the same type has answered.
#[tokio::test]
async fn a_decorator_that_forwards_it_is_asked_each_time() {
    let dir = tempfile::tempdir().unwrap();
    let (store, cipher) = Faulty::new(dir.path());
    let driver = Arc::new(Driver::remembering(&store));
    let [works, refuses] = [false, true].map(|refuses| Forwarding {
        inner: driver.clone(),
        refuses,
    });

    update(&works, &cipher, "data/a").await.unwrap();
    update(&works, &cipher, "data/b").await.unwrap();
    assert_eq!(driver.asked(), 2);
    assert_refused(&refuses, &cipher).await;

    update(&*driver, &cipher, "data/c").await.unwrap();
    assert_eq!(driver.asked(), 3);
    assert_refused(&refuses, &cipher).await;
}

#[tokio::test]
async fn a_decorator_at_the_address_of_a_checked_backend_is_asked() {
    let dir = tempfile::tempdir().unwrap();
    let (store, cipher) = Faulty::new(dir.path());
    let backend = InPlace(Driver::remembering(&store));
    assert!(std::ptr::addr_eq(&raw const backend, &raw const backend.0));

    update(&backend.0, &cipher, "data/a").await.unwrap();
    update(&backend.0, &cipher, "data/b").await.unwrap();

    assert_eq!(backend.0.asked(), 1);
    assert_refused(&backend, &cipher).await;
}

/// A retry decorator from outside. After a failure that may pass, it takes a second one for a delete that was done if
/// the key turns out to be gone.
#[derive(Debug)]
struct ReadsBack(Arc<Driver>);

impl ReadsBack {
    fn posed(&self) -> &dyn Any {
        self
    }
    fn store(&self) -> &Driver {
        &self.0
    }
    fn check(&self) -> Option<&DeleteCasCheck> {
        None
    }
    async fn delete_if(&self, key: &str, expected_etag: &str) -> anyhow::Result<Cas> {
        match self.0.delete_cas(key, expected_etag).await {
            Err(first) if !format!("{first:#}").contains("no conditional delete") => {
                match self.0.delete_cas(key, expected_etag).await {
                    Err(_) if self.0.get(key).await?.1.is_none() => Ok(Cas::Ok),
                    answer => answer,
                }
            }
            answer => answer,
        }
    }
}
backend!(ReadsBack);

/// Nothing has the etag that is asked for, so the decorator's `Cas::Ok` can't be true.
#[tokio::test]
async fn an_ok_from_a_decorator_that_reads_back_is_asked_again() {
    let dir = tempfile::tempdir().unwrap();
    let (store, cipher) = Faulty::new(dir.path());
    let driver = Arc::new(Driver::new(&store, None));
    driver.refuses.store(true, Ordering::Relaxed);
    let reading = ReadsBack(driver.clone());

    store.next(Op::DeleteCas, ANY_CHECK, Fault::Fail);
    let updated = update(&reading, &cipher, "data/a").await;
    store.next(Op::DeleteCas, ANY_CHECK, Fault::Fail);
    let created = create(&reading, &cipher, "data/b").await;

    let stored = s3db::list_all_keys(&*store, "").await.unwrap();
    assert!(stored.is_empty(), "{updated:?} {created:?} {stored:?}");
    for refused in [updated.unwrap_err(), created.unwrap_err()] {
        assert_eq!(ErrorKind::of(&refused), ErrorKind::Refused, "{refused:#}");
    }

    let index = s3db::ShardedIndex::new("sharded", "email", s3db::Segment::Base64);
    store.next(Op::DeleteCas, "sharded/*", Fault::Fail);
    let refused = index.begin_rebalance(&reading, &cipher).await.unwrap_err();
    assert!(!store.has_faults());
    assert_eq!(ErrorKind::of(&refused), ErrorKind::Refused, "{refused:#}");
}

/// Asked again, one whose deletes work answers as it should. That is what it remembers, not the `Cas::Ok`.
#[tokio::test]
async fn a_working_backend_behind_one_is_not_turned_down() {
    let dir = tempfile::tempdir().unwrap();
    let (store, cipher) = Faulty::new(dir.path());
    let driver = Arc::new(Driver::new(&store, None));
    let reading = ReadsBack(driver.clone());

    // Both attempts of the decorator fail, and it says `Cas::Ok`.
    store.next(Op::DeleteCas, ANY_CHECK, Fault::Fail);
    store.next(Op::DeleteCas, ANY_CHECK, Fault::Fail);
    update(&reading, &cipher, "data/a").await.unwrap();

    assert!(!store.has_faults());
    assert_eq!(driver.asked(), 3);
}
