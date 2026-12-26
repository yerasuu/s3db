//! A change of the encryption config, or of the index hash secret, that returned an error
//! must not be applied by a later sweep of the spool: the caller goes on with the old
//! passphrase, which would then no longer open the bucket.

use anyhow::{Result, bail};
use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use s3db::bootstrap::{change_passphrase, get_or_create_cipher, migrate_unwrapped_meta, open_cipher};
use s3db::key_rotation::{KeyRing, forget_key, forget_key_unchecked, get_or_create_keyring, rotate};
use s3db::{
    Backend, Cas, Cipher, CipherAlgorithm, CompressionStrategy, DeleteOutcome, IndexHasher, LocalBackend, LocalEngine,
    LocalParams, ReadSnapshot, RecoveryReport, SpooledBackend,
};
use serde::Serialize;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime};

const CONFIG_KEY: &str = ".conf/encryption.json";
const SECRET_KEY: &str = ".conf/index-hash.json";

/// A store whose writes, and only those, can be made to fail.
#[derive(Debug)]
struct Store {
    inner: LocalBackend,
    down: AtomicBool,
    /// While set, writes land and their answer is lost.
    mute: AtomicBool,
}

#[async_trait::async_trait]
impl Backend for Store {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.inner.get(key).await
    }
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        if self.down.load(Ordering::SeqCst) {
            bail!("remote unreachable");
        }
        let written = self.inner.put_cas(key, body, expected_etag).await;
        if self.mute.load(Ordering::SeqCst) {
            bail!("connection reset after the request was sent");
        }
        written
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

/// An application's decorator that keeps everything under a prefix of its own.
#[derive(Debug)]
struct Prefixed(Arc<dyn Backend>);

impl Prefixed {
    fn key(key: &str) -> String {
        format!("tenant/{key}")
    }
}

#[async_trait::async_trait]
impl Backend for Prefixed {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.0.get(&Self::key(key)).await
    }
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        self.0.put_cas(&Self::key(key), body, expected_etag).await
    }
    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        self.0.delete(&Self::key(key)).await
    }
    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        let keys: Vec<_> = keys.iter().map(|key| Self::key(key)).collect();
        self.0.delete_many(&keys).await
    }
    async fn delete_cas(&self, key: &str, expected_etag: &str) -> Result<Cas> {
        self.0.delete_cas(&Self::key(key), expected_etag).await
    }
    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        let listed = self.0.list_prefix(&Self::key(prefix)).await?;
        let own = |(key, size): (String, u64)| Some((key.strip_prefix("tenant/")?.to_string(), size));
        Ok(listed.into_iter().filter_map(own).collect())
    }
    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.0.get_range(&Self::key(key), offset, len).await
    }
}

struct Bucket {
    dir: tempfile::TempDir,
    store: Arc<Store>,
    db: Arc<SpooledBackend>,
}

impl Bucket {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let params = LocalParams::new(
            dir.path().join("bucket").to_string_lossy().into_owned(),
            LocalEngine::Redb,
        );
        let store = Arc::new(Store {
            inner: LocalBackend::new(&params),
            down: AtomicBool::new(false),
            mute: AtomicBool::new(false),
        });
        let db = Arc::new(SpooledBackend::new(store.clone(), dir.path().join("spool")));
        Bucket { dir, store, db }
    }

    fn down(&self, down: bool) {
        self.store.down.store(down, Ordering::SeqCst);
    }

    async fn everything(&self) -> Vec<(String, Vec<u8>)> {
        let mut all = Vec::new();
        for (key, _) in self.store.list_prefix("").await.unwrap() {
            let body = self.store.get(&key).await.unwrap().0;
            all.push((key, body));
        }
        all
    }

    /// Runs `change` with the store refusing writes, and then the sweep that comes once it
    /// takes them again: the bucket has to be as it was.
    async fn assert_fails_for_good<T>(&self, change: impl Future<Output = Result<T>>) {
        let before = self.everything().await;
        self.down(true);
        let failed = change.await;
        self.down(false);
        assert!(failed.is_err());
        assert_eq!(self.db.recover_pending().await.unwrap(), RecoveryReport::default());
        assert!(self.everything().await == before, "applied after it had failed");
    }

    /// Leaves in the spool what a process of an earlier release, gone by now, had queued.
    fn queue_as_before(&self, key: &str, body: &[u8], expected_etag: Option<&str>) -> PathBuf {
        #[derive(Serialize)]
        struct PendingWrite<'a> {
            key: &'a str,
            expected_etag: Option<&'a str>,
            body: &'a [u8],
        }
        let spool = self.dir.path().join("spool");
        std::fs::create_dir_all(&spool).unwrap();
        let file = spool.join("00112233445566778899aabbccddeeff.redb");
        let write = rmp_serde::to_vec_named(&PendingWrite {
            key,
            expected_etag,
            body,
        });
        let table: redb::TableDefinition<&str, &[u8]> = redb::TableDefinition::new("pending_writes");
        let db = redb::Database::create(&file).unwrap();
        let txn = db.begin_write().unwrap();
        txn.open_table(table)
            .unwrap()
            .insert("0a", write.unwrap().as_slice())
            .unwrap();
        txn.commit().unwrap();
        drop(db);
        let handle = std::fs::File::options().write(true).open(&file).unwrap();
        handle
            .set_modified(SystemTime::now() - Duration::from_secs(120))
            .unwrap();
        file
    }
}

fn none() -> HashMap<String, String> {
    HashMap::new()
}

/// A bucket rotated once, from `p1` to `p2`, with the id of the retired key.
async fn rotated() -> (Bucket, KeyRing, String) {
    let bucket = Bucket::new();
    let mut ring = get_or_create_keyring(bucket.db.as_ref(), "p1", &none()).await.unwrap();
    let old = ring.active_key_id().to_string();
    rotate(bucket.db.as_ref(), &mut ring, "p2").await.unwrap();
    (bucket, ring, old)
}

#[tokio::test]
async fn a_rotation_that_failed_is_not_applied_later() {
    let bucket = Bucket::new();
    let mut ring = get_or_create_keyring(bucket.db.as_ref(), "p1", &none()).await.unwrap();
    let active = ring.active_key_id().to_string();

    bucket
        .assert_fails_for_good(rotate(bucket.db.as_ref(), &mut ring, "p2"))
        .await;

    let opened = get_or_create_keyring(bucket.db.as_ref(), "p1", &none()).await.unwrap();
    assert_eq!(opened.active_key_id(), active);
    // Nor does it stand in the way of the next one.
    rotate(bucket.db.as_ref(), &mut ring, "p3").await.unwrap();
}

/// The spool then sees the config under another key.
#[tokio::test]
async fn nor_under_a_decorator_that_renames_keys() {
    let bucket = Bucket::new();
    let db = Prefixed(bucket.db.clone());
    let mut ring = get_or_create_keyring(&db, "p1", &none()).await.unwrap();
    bucket.assert_fails_for_good(rotate(&db, &mut ring, "p2")).await;
    get_or_create_keyring(&db, "p1", &none()).await.unwrap();
    let cipher = ring.cipher().unwrap();
    bucket
        .assert_fails_for_good(IndexHasher::get_or_create(&db, &cipher))
        .await;
}

/// The answer that got lost is asked for again, so this one is no failure.
#[tokio::test]
async fn a_rotation_whose_answer_was_lost_is_done() {
    let bucket = Bucket::new();
    let mut ring = get_or_create_keyring(bucket.db.as_ref(), "p1", &none()).await.unwrap();
    let old = ring.active_key_id().to_string();
    bucket.store.mute.store(true, Ordering::SeqCst);
    let new = rotate(bucket.db.as_ref(), &mut ring, "p2").await.unwrap();
    bucket.store.mute.store(false, Ordering::SeqCst);
    assert_eq!(ring.active_key_id(), new);
    assert_eq!(bucket.db.recover_pending().await.unwrap(), RecoveryReport::default());
    let retired = HashMap::from([(old, "p1".to_string())]);
    get_or_create_keyring(bucket.db.as_ref(), "p2", &retired).await.unwrap();
}

/// Told that the key is still there, other processes may go on sealing under it.
#[tokio::test]
async fn a_key_that_failed_to_be_forgotten_is_not_forgotten_later() {
    let (bucket, ring, old) = rotated().await;
    bucket
        .assert_fails_for_good(forget_key(bucket.db.as_ref(), &ring, &old))
        .await;
    bucket
        .assert_fails_for_good(forget_key_unchecked(bucket.db.as_ref(), &ring, &old))
        .await;
}

#[tokio::test]
async fn a_passphrase_change_that_failed_is_not_applied_later() {
    let bucket = Bucket::new();
    get_or_create_cipher(bucket.db.as_ref(), "p1").await.unwrap();
    bucket
        .assert_fails_for_good(change_passphrase(bucket.db.as_ref(), "p1", "p2"))
        .await;
    open_cipher(bucket.db.as_ref(), "p1").await.unwrap();
}

#[tokio::test]
async fn an_upgrade_of_the_config_that_failed_is_not_applied_later() {
    let bucket = Bucket::new();
    let salt = [7; 16];
    let key = Cipher::legacy_key_v0("pw", &salt).unwrap();
    let verifier = Cipher::from_key(&key, CipherAlgorithm::default())
        .seal(
            ".conf/encryption.json#verifier",
            b"gits3bridge-verifier-v1",
            CompressionStrategy::None,
        )
        .unwrap();
    let old = serde_json::json!({ "salt": BASE64.encode(salt), "verifier": BASE64.encode(verifier) });
    let old = serde_json::to_vec(&old).unwrap();
    assert_eq!(bucket.store.put_cas(CONFIG_KEY, old, None).await.unwrap(), Cas::Ok);
    let upgrade = migrate_unwrapped_meta(bucket.db.as_ref(), "pw", CipherAlgorithm::default());
    bucket.assert_fails_for_good(upgrade).await;
}

/// The next attempt may be with another passphrase, or on a config put back from a copy.
#[tokio::test]
async fn a_bucket_that_failed_to_be_set_up_is_not_set_up_later() {
    let bucket = Bucket::new();
    bucket
        .assert_fails_for_good(get_or_create_cipher(bucket.db.as_ref(), "p1"))
        .await;
    bucket
        .assert_fails_for_good(get_or_create_keyring(bucket.db.as_ref(), "p1", &none()))
        .await;
}

/// As an application does to put a copy of it back.
#[tokio::test]
async fn a_direct_write_of_either_object_that_failed_is_not_applied_later() {
    let bucket = Bucket::new();
    for key in [CONFIG_KEY, SECRET_KEY] {
        bucket
            .assert_fails_for_good(bucket.db.put_cas(key, b"copy".to_vec(), None))
            .await;
    }
}

/// Late, a completion would leave the indexes without what was claimed under the secret
/// that the caller was told is still in use.
#[tokio::test]
async fn a_change_of_the_index_hash_secret_that_failed_is_not_applied_later() {
    let bucket = Bucket::new();
    let db = bucket.db.as_ref();
    let cipher = get_or_create_cipher(db, "p1").await.unwrap();
    bucket
        .assert_fails_for_good(IndexHasher::get_or_create(db, &cipher))
        .await;
    IndexHasher::get_or_create(db, &cipher).await.unwrap();
    bucket
        .assert_fails_for_good(IndexHasher::begin_rehash(db, &cipher))
        .await;
    let next = IndexHasher::begin_rehash(db, &cipher).await.unwrap();
    bucket
        .assert_fails_for_good(IndexHasher::complete_rehash(db, &cipher, &next))
        .await;
    bucket
        .assert_fails_for_good(IndexHasher::abandon_rehash(db, &cipher, &next))
        .await;
    IndexHasher::complete_rehash(db, &cipher, &next).await.unwrap();
}

/// Nobody has the snapshot, so nobody could close it: it would hold back `gc::sweep` for
/// as long as was asked for.
#[tokio::test]
async fn a_snapshot_that_failed_to_open_leaves_no_lease_later() {
    let bucket = Bucket::new();
    let cipher = get_or_create_cipher(bucket.db.as_ref(), "p1").await.unwrap();
    bucket
        .assert_fails_for_good(ReadSnapshot::open(bucket.db.as_ref(), &cipher, Duration::MAX))
        .await;
}

/// What `change` makes of `config`, without touching the bucket it is of.
async fn changed(config: &[u8], change: impl AsyncFnOnce(&Store)) -> Vec<u8> {
    let copy = Bucket::new();
    let put = copy.store.put_cas(CONFIG_KEY, config.to_vec(), None).await;
    assert_eq!(put.unwrap(), Cas::Ok);
    change(copy.store.as_ref()).await;
    copy.store.get(CONFIG_KEY).await.unwrap().0
}

/// Up to v0.7.1 they were queued, and the caller had the error by then.
#[tokio::test]
async fn a_config_change_queued_by_an_earlier_release_is_dropped() {
    let (bucket, mut ring, old) = rotated().await;
    let (config, etag) = bucket.store.get(CONFIG_KEY).await.unwrap();
    let forgotten = changed(&config, async |copy: &Store| {
        forget_key_unchecked(copy, &ring, &old).await.unwrap();
    })
    .await;
    let rotated_again = changed(&config, async |copy: &Store| {
        rotate(copy, &mut ring, "p3").await.unwrap();
    })
    .await;
    let retired = HashMap::from([(old, "p1".to_string())]);

    for queued in [forgotten, rotated_again] {
        assert!(queued != config);
        let file = bucket.queue_as_before(CONFIG_KEY, &queued, etag.as_deref());
        let report = bucket.db.recover_pending().await.unwrap();
        assert_eq!((report.resolved, report.still_pending), (1, 0));
        assert!(!file.exists());
        assert!(bucket.store.get(CONFIG_KEY).await.unwrap().0 == config);
        get_or_create_keyring(bucket.db.as_ref(), "p2", &retired).await.unwrap();
    }
}

/// Delivered, it would set the bucket up under a passphrase that was corrected since.
#[tokio::test]
async fn a_new_config_queued_by_an_earlier_release_is_dropped_and_the_rest_delivered() {
    let bucket = Bucket::new();
    let other = Bucket::new();
    get_or_create_cipher(other.store.as_ref(), "mistyped").await.unwrap();
    let config = other.store.get(CONFIG_KEY).await.unwrap().0;
    bucket.queue_as_before(CONFIG_KEY, &config, None);
    assert_eq!(bucket.db.recover_pending().await.unwrap().resolved, 1);
    assert_eq!(bucket.everything().await, []);

    // One of a collection that happens to end the same is owed as ever.
    let entry = "notes/.conf/encryption.json";
    bucket.queue_as_before(entry, b"value", None);
    assert_eq!(bucket.db.recover_pending().await.unwrap().resolved, 1);
    assert_eq!(bucket.store.get(entry).await.unwrap().0, b"value");
    assert!(!has_files(&bucket.dir.path().join("spool")));
}

fn has_files(spool: &Path) -> bool {
    std::fs::read_dir(spool).unwrap().next().is_some()
}
