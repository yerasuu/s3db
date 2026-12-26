//! A change of the encryption config, or of the index hash secret, that returned an error
//! must not be applied by a later sweep of the spool: the caller goes on with the old
//! passphrase, which would then no longer open the bucket.

use crate::bucket::{Bucket, Renamed, Store};
use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use s3db::bootstrap::{change_passphrase, get_or_create_cipher, migrate_unwrapped_meta, open_cipher};
use s3db::key_rotation::{KeyRing, forget_key, forget_key_unchecked, get_or_create_keyring, rotate};
use s3db::{Backend, Cas, Cipher, CipherAlgorithm, CompressionStrategy, IndexHasher, ReadSnapshot, RecoveryReport};
use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::Ordering;
use std::time::Duration;

const CONFIG_KEY: &str = ".conf/encryption.json";
const SECRET_KEY: &str = ".conf/index-hash.json";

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
    let db = Renamed(bucket.db.clone());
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
    std::fs::read_dir(spool)
        .unwrap()
        .any(|entry| entry.unwrap().path().is_file())
}
