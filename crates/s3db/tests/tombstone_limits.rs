//! Whoever can write to a bucket decides how many tombstones a collection has, so what is kept of them in memory is
//! limited. A sweep still goes over all of them, and deletes nothing of a name whose tombstones it can't hold.

use s3db::backend::{DeleteOutcome, is_permanent};
use s3db::gc::{GcConfig, sweep};
use s3db::{Backend, Cas, Cipher, Collection, ErrorKind, LocalEngine, LocalParams, RedbBackend};
use std::path::Path;
use std::time::Duration;

const NOTES: Collection = Collection::new("notes");
const LIMIT: u64 = 60 * 1000;

fn cipher() -> Cipher {
    Cipher::derive("a passphrase", &[5; 16]).unwrap()
}

fn bucket(dir: &Path) -> RedbBackend {
    RedbBackend::new(&LocalParams::new(dir.to_str().unwrap(), LocalEngine::Redb))
}

/// The bucket with a limit below what a configuration takes, so that a few hundred objects at most are over it.
#[derive(Debug)]
struct Small(RedbBackend);

#[async_trait::async_trait]
impl Backend for Small {
    fn max_list_bytes(&self) -> u64 {
        LIMIT
    }
    async fn get(&self, key: &str) -> anyhow::Result<(Vec<u8>, Option<String>)> {
        self.0.get(key).await
    }
    async fn put_cas(&self, key: &str, body: Vec<u8>, etag: Option<&str>) -> anyhow::Result<Cas> {
        self.0.put_cas(key, body, etag).await
    }
    async fn delete(&self, key: &str) -> anyhow::Result<DeleteOutcome> {
        self.0.delete(key).await
    }
    async fn delete_many(&self, keys: &[String]) -> anyhow::Result<DeleteOutcome> {
        self.0.delete_many(keys).await
    }
    async fn delete_cas(&self, key: &str, etag: &str) -> anyhow::Result<Cas> {
        self.0.delete_cas(key, etag).await
    }
    async fn list_prefix(&self, prefix: &str) -> anyhow::Result<Vec<(String, u64)>> {
        self.0.list_prefix(prefix).await
    }
    async fn get_range(&self, key: &str, offset: u64, len: u64) -> anyhow::Result<Vec<u8>> {
        self.0.get_range(key, offset, len).await
    }
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

async fn delete(b: &RedbBackend, name: &str) {
    assert_eq!(NOTES.put(b, &cipher(), name, &"v", None).await.unwrap(), Cas::Ok);
    NOTES.delete(b, &cipher(), name).await.unwrap();
}

#[track_caller]
fn assert_refused<T: std::fmt::Debug>(result: anyhow::Result<T>) {
    let error = result.map(drop).unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Refused, "{error:#}");
    assert!(is_permanent(&error), "{error:#}");
    assert!(format!("{error:#}").contains("max_list_bytes"), "{error:#}");
}

fn all_at_once() -> GcConfig {
    GcConfig::default().with_tombstone_purge_age(Duration::ZERO)
}

#[tokio::test]
async fn a_list_of_tombstones_over_the_limit_is_refused_and_a_sweep_goes_over_all_of_them() {
    let dir = tempfile::tempdir().unwrap();
    let setup = bucket(dir.path());
    // Their keys only have the hashes of the names: the list takes several times what the listing does.
    let count = 150;
    for at in 0..count {
        delete(&setup, &format!("{at:03}{}", "n".repeat(500))).await;
    }
    let b = Small(setup);
    assert_refused(NOTES.list_tombstones(&b, &cipher()).await);
    tokio::time::sleep(Duration::from_millis(5)).await;
    let report = sweep(&b, &cipher(), &NOTES, &all_at_once()).await.unwrap();
    assert_eq!(report.tombstones_forgotten, count);
    assert_eq!(NOTES.list_tombstones(&b, &cipher()).await.unwrap(), []);
}

#[tokio::test]
async fn a_sweep_deletes_nothing_of_a_name_whose_tombstones_are_over_the_limit_and_does_the_rest() {
    let dir = tempfile::tempdir().unwrap();
    let setup = bucket(dir.path());
    delete(&setup, "kept-out").await;
    let real = setup.list_prefix("notes/.deleted/.by-hash/").await.unwrap().remove(0).0;
    let (of_name, _) = real.rsplit_once('/').unwrap();
    // Damaged ones next to it, each of which takes its key and why it can't be read.
    for at in 1..=200u64 {
        let key = format!("{of_name}/{at:016x}-{at:016x}.json");
        assert_eq!(setup.put_cas(&key, b"garbage".to_vec(), None).await.unwrap(), Cas::Ok);
    }
    delete(&setup, "other").await;
    let b = Small(setup);
    tokio::time::sleep(Duration::from_millis(5)).await;
    assert_refused(sweep(&b, &cipher(), &NOTES, &all_at_once()).await);
    let left = b.list_prefix("notes/.deleted/.by-hash/").await.unwrap();
    assert_eq!(left.len(), 201);
    assert!(left.iter().all(|(key, _)| key.starts_with(of_name)), "{left:?}");
}
