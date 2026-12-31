//! `Collection::get_many` answers for each name on its own.

use crate::faulty::{Fault, Faulty, Op};
use s3db::error::is_undecodable;
use s3db::{
    Backend, CacheConfig, CachedBackend, Cas, Cipher, CipherAlgorithm, Collection, DeleteOutcome, ErrorKind,
    MAX_OBJECT_BYTES, MemoryBudget,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

const NOTES: Collection = Collection::new("notes");

async fn put(backend: &dyn Backend, cipher: &Cipher, name: &str, value: u32) {
    assert_eq!(NOTES.put(backend, cipher, name, &value, None).await.unwrap(), Cas::Ok);
}

#[tokio::test]
async fn each_name_gets_its_own_answer_in_its_own_place() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let store = backend.as_ref();
    for (name, value) in [("a", 1), ("b", 2), ("c", 3)] {
        put(store, &cipher, name, value).await;
    }
    assert_eq!(
        NOTES.put(store, &cipher, "text", &"no number", None).await.unwrap(),
        Cas::Ok
    );
    let other_key = Cipher::from_key(&[1; 32], CipherAlgorithm::default());
    put(store, &other_key, "locked", 4).await;
    backend.next(Op::Get, "notes/b.json", Fault::Fail);

    let asked = ["c", "absent", "b", "text", "locked", "../a", "a", "c"].map(str::to_string);
    let found = NOTES
        .get_many::<u32>(store, &cipher, &asked, MemoryBudget::default())
        .await;

    assert_eq!(found.len(), asked.len());
    for (place, value) in [(0, 3), (6, 1), (7, 3)] {
        let alone = NOTES.get::<u32>(store, &cipher, &asked[place]).await.unwrap();
        assert_eq!(alone.0, Some(value));
        assert_eq!(found[place].as_ref().unwrap(), &alone);
    }
    assert_eq!(found[1].as_ref().unwrap(), &(None, None));
    let error = |place: usize| found[place].as_ref().unwrap_err();
    assert_eq!(ErrorKind::of(error(2)), ErrorKind::Other, "the store failed");
    assert!(is_undecodable(error(3)));
    assert_eq!(ErrorKind::of(error(4)), ErrorKind::Corrupt);
    assert!(!is_undecodable(error(4)), "it is fine under its own key");
    assert_eq!(ErrorKind::of(error(5)), ErrorKind::InvalidInput);
}

#[tokio::test]
async fn a_name_created_since_a_cache_missed_it_is_found() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let ours = CachedBackend::new(backend.clone(), CacheConfig::default());
    assert_eq!(NOTES.get::<u32>(&ours, &cipher, "a").await.unwrap().0, None);
    put(backend.sibling().as_ref(), &cipher, "a", 1).await;

    let found = NOTES
        .get_many::<u32>(&ours, &cipher, &["a".to_string()], MemoryBudget::default())
        .await;
    assert_eq!(found[0].as_ref().unwrap().0, Some(1));
}

/// Counts the reads under way.
#[derive(Debug, Default)]
struct Counting {
    now: AtomicUsize,
    most: AtomicUsize,
}

#[async_trait::async_trait]
impl Backend for Counting {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    async fn get(&self, _key: &str) -> anyhow::Result<(Vec<u8>, Option<String>)> {
        let now = self.now.fetch_add(1, Ordering::SeqCst) + 1;
        self.most.fetch_max(now, Ordering::SeqCst);
        tokio::task::yield_now().await;
        self.now.fetch_sub(1, Ordering::SeqCst);
        Ok((Vec::new(), None))
    }
    async fn put_cas(&self, _: &str, _: Vec<u8>, _: Option<&str>) -> anyhow::Result<Cas> {
        anyhow::bail!("read-only")
    }
    async fn delete(&self, _: &str) -> anyhow::Result<DeleteOutcome> {
        anyhow::bail!("read-only")
    }
    async fn delete_cas(&self, _: &str, _: &str) -> anyhow::Result<Cas> {
        anyhow::bail!("read-only")
    }
    async fn delete_many(&self, _: &[String]) -> anyhow::Result<DeleteOutcome> {
        anyhow::bail!("read-only")
    }
    async fn list_prefix(&self, _: &str) -> anyhow::Result<Vec<(String, u64)>> {
        anyhow::bail!("read-only")
    }
    async fn get_range(&self, _: &str, _: u64, _: u64) -> anyhow::Result<Vec<u8>> {
        anyhow::bail!("read-only")
    }
}

/// In a task of its own, which takes a future that is `Send`.
#[tokio::test]
async fn no_more_is_read_at_once_than_the_budget_allows() {
    let backend = Arc::new(Counting::default());
    let reading = backend.clone();
    let found = tokio::spawn(async move {
        let cipher = Cipher::from_key(&[1; 32], CipherAlgorithm::default());
        let asked: Vec<String> = (0..50).map(|n| n.to_string()).collect();
        let budget = MemoryBudget::new(3 * MAX_OBJECT_BYTES);
        NOTES.get_many::<u32>(reading.as_ref(), &cipher, &asked, budget).await
    });
    assert_eq!(found.await.unwrap().len(), 50);
    assert_eq!(backend.most.load(Ordering::SeqCst), 3);
}
