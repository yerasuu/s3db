//! What a spool does with a queued creation whose delivery got no answer, once somebody else has
//! deleted the entry, on a store with the etags S3 gives: the MD5 of the body.

use anyhow::{Result, bail};
use md5::{Digest, Md5};
use s3db::cipher::KEY_LEN;
use s3db::{
    Backend, Cas, Cipher, CipherAlgorithm, Collection, CompressionStrategy, DeleteOutcome, PurgeState, RecoveryReport,
    SpooledBackend,
};
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

const USERS: Collection = Collection::new("app/users");

type Objects = Arc<Mutex<BTreeMap<String, Vec<u8>>>>;

/// One process's connection to the store.
#[derive(Debug, Default)]
struct Store {
    objects: Objects,
    /// The next write goes through, and from then on nothing is answered.
    lands_then_down: AtomicBool,
    down: AtomicBool,
    archives_down: AtomicBool,
}

impl Store {
    fn other_process(&self) -> Store {
        Store {
            objects: self.objects.clone(),
            ..Store::default()
        }
    }

    fn answer(&self, key: &str) -> Result<()> {
        let is_archive = key.contains("/.history/");
        if self.down.load(Ordering::SeqCst) || (is_archive && self.archives_down.load(Ordering::SeqCst)) {
            bail!("no answer for {key}");
        }
        Ok(())
    }
}

fn etag(body: &[u8]) -> String {
    let hex: String = Md5::digest(body).iter().map(|byte| format!("{byte:02x}")).collect();
    format!("\"{hex}\"")
}

#[async_trait::async_trait]
impl Backend for Store {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.answer(key)?;
        let stored = self.objects.lock().unwrap().get(key).cloned();
        Ok(stored.map_or((Vec::new(), None), |body| {
            let etag = etag(&body);
            (body, Some(etag))
        }))
    }

    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        self.answer(key)?;
        {
            let mut objects = self.objects.lock().unwrap();
            if objects.get(key).map(|body| etag(body)).as_deref() != expected_etag {
                return Ok(Cas::Conflict);
            }
            objects.insert(key.to_string(), body);
        }
        if self.lands_then_down.swap(false, Ordering::SeqCst) {
            self.down.store(true, Ordering::SeqCst);
        }
        self.answer(key)?;
        Ok(Cas::Ok)
    }

    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        self.answer(key)?;
        self.objects.lock().unwrap().remove(key);
        Ok(DeleteOutcome::new(1, 1))
    }

    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        for key in keys {
            self.delete(key).await?.ensure_complete()?;
        }
        Ok(DeleteOutcome::new(keys.len(), keys.len()))
    }

    async fn delete_cas(&self, key: &str, expected_etag: &str) -> Result<Cas> {
        self.answer(key)?;
        let mut objects = self.objects.lock().unwrap();
        if objects.get(key).map(|body| etag(body)).as_deref() != Some(expected_etag) {
            return Ok(Cas::Conflict);
        }
        objects.remove(key);
        Ok(Cas::Ok)
    }

    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        self.answer(prefix)?;
        let objects = self.objects.lock().unwrap();
        let listed = objects.iter().filter(|(key, _)| key.starts_with(prefix));
        Ok(listed.map(|(key, body)| (key.clone(), body.len() as u64)).collect())
    }

    async fn get_range(&self, key: &str, _: u64, _: u64) -> Result<Vec<u8>> {
        bail!("nothing here reads a range of {key}")
    }
}

struct Setup {
    store: Arc<Store>,
    spooled: SpooledBackend,
    other: Store,
    cipher: Cipher,
}

fn encrypting() -> Cipher {
    Cipher::from_key(&[29; KEY_LEN], CipherAlgorithm::XChaCha20Poly1305)
}

fn setup(root: &Path) -> Setup {
    let store = Arc::new(Store::default());
    Setup {
        spooled: SpooledBackend::new(store.clone(), root.join("spool")),
        other: store.other_process(),
        store,
        cipher: encrypting(),
    }
}

impl Setup {
    async fn enqueue(&self, collection: &Collection, name: &str) {
        let key = collection.key(name).unwrap();
        let value = rmp_serde::to_vec_named(&1u32).unwrap();
        let sealed = self.cipher.seal(&key, &value, CompressionStrategy::None).unwrap();
        self.spooled.enqueue(&key, sealed, None).await.unwrap();
    }

    /// The creation is delivered, but nobody gets the answer.
    async fn create_unanswered(&self, collection: &Collection, name: &str) {
        self.enqueue(collection, name).await;
        self.store.lands_then_down.store(true, Ordering::SeqCst);
        assert_eq!(self.spooled.recover_pending().await.unwrap(), report(0, 1));
        self.store.down.store(false, Ordering::SeqCst);
        assert_eq!(self.value(collection, name).await, Some(1));
    }

    /// The creation never reaches the store.
    async fn create_offline(&self, name: &str) {
        self.enqueue(&USERS, name).await;
        assert_eq!(self.value(&USERS, name).await, None);
    }

    async fn value(&self, collection: &Collection, name: &str) -> Option<u32> {
        collection.get(&self.other, &self.cipher, name).await.unwrap().0
    }

    async fn delete_elsewhere(&self, collection: &Collection, name: &str) {
        assert_eq!(
            collection.delete(&self.other, &self.cipher, name).await.unwrap(),
            PurgeState::Purged
        );
        assert_eq!(self.value(collection, name).await, None);
    }
}

fn report(resolved: usize, still_pending: usize) -> RecoveryReport {
    let mut report = RecoveryReport::default();
    report.resolved = resolved;
    report.still_pending = still_pending;
    report
}

#[tokio::test]
async fn a_landed_creation_does_not_come_back_after_a_delete_elsewhere() {
    const BUCKETED: Collection = Collection::new("app/users").with_hash_prefix(16);
    const NESTED: Collection = Collection::new_with_suffix("repos", "/.conf/config.json");
    let cases = [
        (USERS, "alice"),
        (USERS, "acme/web.json"),
        (BUCKETED, "alice"),
        (NESTED, "acme/web"),
        (USERS.without_history(), "alice"),
    ];
    for (collection, name) in cases {
        let dir = tempfile::tempdir().unwrap();
        let s = setup(dir.path());
        s.create_unanswered(&collection, name).await;
        s.delete_elsewhere(&collection, name).await;

        assert_eq!(s.spooled.recover_pending().await.unwrap(), report(1, 0));

        assert_eq!(s.value(&collection, name).await, None, "{collection:?} {name}");
        assert_eq!(s.spooled.recover_pending().await.unwrap(), report(0, 0));
    }
}

#[tokio::test]
async fn a_landed_creation_does_not_come_back_after_an_update_and_a_delete() {
    let dir = tempfile::tempdir().unwrap();
    let s = setup(dir.path());
    s.create_unanswered(&USERS, "alice").await;
    let (_, etag) = USERS.get::<u32>(&s.other, &s.cipher, "alice").await.unwrap();
    let updated = USERS.put(&s.other, &s.cipher, "alice", &2u32, etag.as_deref()).await;
    assert_eq!(updated.unwrap(), Cas::Ok);
    s.delete_elsewhere(&USERS, "alice").await;

    assert_eq!(s.spooled.recover_pending().await.unwrap(), report(1, 0));

    assert_eq!(s.value(&USERS, "alice").await, None);
}

/// The history that is there is of an equal value of somebody else's, deleted
/// before the creation or after it.
#[tokio::test]
async fn a_creation_that_never_landed_is_still_delivered() {
    for cipher in [encrypting(), Cipher::disabled()] {
        for deleted_before in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let s = Setup {
                cipher: cipher.clone(),
                ..setup(dir.path())
            };
            if !deleted_before {
                s.create_offline("alice").await;
            }
            let theirs = USERS.put(&s.other, &s.cipher, "alice", &1u32, None).await;
            assert_eq!(theirs.unwrap(), Cas::Ok);
            s.delete_elsewhere(&USERS, "alice").await;
            if deleted_before {
                s.create_offline("alice").await;
            }

            assert_eq!(s.spooled.recover_pending().await.unwrap(), report(1, 0));

            assert_eq!(s.value(&USERS, "alice").await, Some(1));
        }
    }
}

#[tokio::test]
async fn a_creation_waits_while_the_history_cannot_be_read() {
    let dir = tempfile::tempdir().unwrap();
    let s = setup(dir.path());
    s.create_unanswered(&USERS, "alice").await;
    s.delete_elsewhere(&USERS, "alice").await;

    s.store.archives_down.store(true, Ordering::SeqCst);
    assert_eq!(s.spooled.recover_pending().await.unwrap(), report(0, 1));
    s.store.archives_down.store(false, Ordering::SeqCst);
    assert_eq!(s.spooled.recover_pending().await.unwrap(), report(1, 0));

    assert_eq!(s.value(&USERS, "alice").await, None);
}
