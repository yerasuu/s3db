//! Deadlines of entries whose name fits in a path component but not with `.json`
//! after it, which is where they are usually kept.
#![allow(deprecated)]

use s3db::backup::{BackupOptions, Destination, RestoreOptions, Source, backup_collection, restore_collection};
use s3db::key_rotation::{SkipReason, get_or_create_keyring, reencrypt, rotate};
use s3db::ttl::{ExpiryReport, clear_expiry, expire_due, expiry_of, set_expiry};
use s3db::{
    Backend, Cas, Cipher, CipherAlgorithm, Collection, ExpiryConfig, LocalBackend, LocalEngine, LocalParams, get_json,
    list_all_keys, put_json,
};
use serde_json::Value;
use std::collections::HashMap;
use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const REPOS: Collection = Collection::new_with_suffix("repos", "/.conf/config.json");

fn open(root: &Path, engine: LocalEngine) -> LocalBackend {
    LocalBackend::new(&LocalParams::new(root.to_string_lossy().into_owned(), engine))
}

fn cipher() -> Cipher {
    Cipher::from_key(&[7; 32], CipherAlgorithm::default())
}

/// With `.json` and the suffix of a lock file after it, 242 bytes are already too many.
fn names() -> [String; 3] {
    [242, 250, 255].map(|length| format!("team/{}", "n".repeat(length)))
}

fn at(seconds: u64) -> SystemTime {
    UNIX_EPOCH + Duration::from_secs(seconds)
}

const FAR: u64 = 32_000_000_000;

async fn create(backend: &dyn Backend, name: &str) {
    let put = REPOS.put(backend, &cipher(), name, &1u32, None).await;
    assert_eq!(put.unwrap(), Cas::Ok);
}

async fn value(backend: &dyn Backend, name: &str) -> Option<u32> {
    REPOS.get(backend, &cipher(), name).await.unwrap().0
}

async fn set(backend: &dyn Backend, name: &str, seconds: u64) {
    set_expiry(backend, &cipher(), &REPOS, name, at(seconds)).await.unwrap();
}

async fn deadline(backend: &dyn Backend, name: &str) -> Option<SystemTime> {
    expiry_of(backend, &cipher(), &REPOS, name).await.unwrap()
}

async fn expire(backend: &dyn Backend) -> ExpiryReport {
    let report = expire_due(backend, &cipher(), &REPOS, SystemTime::now(), &ExpiryConfig::default()).await;
    report.unwrap()
}

/// Everything kept about deadlines.
async fn records(backend: &dyn Backend) -> Vec<String> {
    let mut keys = list_all_keys(backend, "repos/.expiry/").await.unwrap();
    keys.extend(list_all_keys(backend, "repos/.expiry-at/").await.unwrap());
    keys
}

#[tokio::test]
async fn an_entry_with_a_long_name_expires() {
    for name in names() {
        let dir = tempfile::tempdir().unwrap();
        let backend = open(dir.path(), LocalEngine::Files);
        create(&backend, &name).await;
        assert_eq!(deadline(&backend, &name).await, None);
        set(&backend, &name, FAR).await;
        assert_eq!(deadline(&backend, &name).await, Some(at(FAR)));
        assert_eq!(expire(&backend).await, ExpiryReport::default());

        set(&backend, &name, 5).await;
        assert_eq!(records(&backend).await.len(), 2, "the marker replaced goes");
        let report = expire(&backend).await;
        assert_eq!((report.expired, report.failures.len()), (1, 0), "{report:?}");
        assert_eq!(value(&backend, &name).await, None);
        assert_eq!(records(&backend).await, Vec::<String>::new());
        REPOS.restore::<u32>(&backend, &cipher(), &name).await.unwrap();
        assert_eq!(value(&backend, &name).await, Some(1));
    }
}

#[tokio::test]
async fn the_deadline_of_a_long_name_is_cancelled() {
    for name in names() {
        let dir = tempfile::tempdir().unwrap();
        let backend = open(dir.path(), LocalEngine::Files);
        create(&backend, &name).await;
        clear_expiry(&backend, &cipher(), &REPOS, &name).await.unwrap();
        set(&backend, &name, 5).await;
        clear_expiry(&backend, &cipher(), &REPOS, &name).await.unwrap();
        assert_eq!(deadline(&backend, &name).await, None);
        assert_eq!(expire(&backend).await, ExpiryReport::default());
        assert_eq!(value(&backend, &name).await, Some(1));
    }
}

/// A bucket copied to where the usual key fits keeps its deadlines.
#[tokio::test]
async fn the_deadline_of_a_long_name_holds_after_the_bucket_is_moved() {
    for name in names() {
        for then in [None, Some(6), Some(FAR)] {
            let dir = tempfile::tempdir().unwrap();
            let from = open(&dir.path().join("files"), LocalEngine::Files);
            create(&from, &name).await;
            set(&from, &name, 5).await;
            let to = open(&dir.path().join("redb"), LocalEngine::Redb);
            for key in list_all_keys(&from, "").await.unwrap() {
                let (body, _) = from.get(&key).await.unwrap();
                assert_eq!(to.put_cas(&key, body, None).await.unwrap(), Cas::Ok);
            }
            assert_eq!(deadline(&to, &name).await, Some(at(5)));
            if let Some(seconds) = then {
                set(&to, &name, seconds).await;
                assert_eq!(deadline(&to, &name).await, Some(at(seconds)));
            }
            let expires = then != Some(FAR);
            assert_eq!(expire(&to).await.expired, u64::from(expires));
            assert_eq!(value(&to, &name).await, (!expires).then_some(1));
        }
    }
}

#[tokio::test]
async fn a_backup_holds_the_deadline_of_a_long_name() {
    let cipher = cipher();
    for name in names() {
        let dir = tempfile::tempdir().unwrap();
        let live = open(&dir.path().join("live"), LocalEngine::Files);
        create(&live, &name).await;
        set(&live, &name, FAR).await;
        let backup = open(&dir.path().join("backup"), LocalEngine::Redb);
        let (from, to) = (Source::new(&live, &cipher), Destination::new(&backup, &cipher));
        let manifest = backup_collection(from, to, &REPOS, "one", BackupOptions::default()).await;
        assert_eq!(manifest.unwrap().expiry_deadlines, 1);

        let dest = open(&dir.path().join("dest"), LocalEngine::Files);
        let (from, to) = (Source::new(&backup, &cipher), Destination::new(&dest, &cipher));
        restore_collection(from, to, &REPOS, "one", RestoreOptions::default())
            .await
            .unwrap();
        assert_eq!(value(&dest, &name).await, Some(1));
        assert_eq!(deadline(&dest, &name).await, Some(at(FAR)));
    }
}

/// Sealed again, an entry that a sweep had claimed would never expire.
#[tokio::test]
async fn a_claimed_entry_with_a_long_name_is_left_for_the_sweep() {
    for name in names() {
        let dir = tempfile::tempdir().unwrap();
        let backend = open(dir.path(), LocalEngine::Files);
        let mut ring = get_or_create_keyring(&backend, "p1", &HashMap::new()).await.unwrap();
        let old = ring.cipher().unwrap();
        let put = REPOS.put(&backend, &old, &name, &1u32, None).await;
        assert_eq!(put.unwrap(), Cas::Ok);
        set_expiry(&backend, &old, &REPOS, &name, at(5)).await.unwrap();
        let key = list_all_keys(&backend, "repos/.expiry-at/").await.unwrap().remove(0);
        let (mut mark, etag) = get_json::<Value>(&backend, &key, &old).await.unwrap();
        mark["expires_at_ms"] = Value::from(u64::MAX);
        let claimed = put_json(&backend, &key, &mark, etag.as_deref(), &old).await;
        assert_eq!(claimed.unwrap(), Cas::Ok);

        rotate(&backend, &mut ring, "p2").await.unwrap();
        let report = reencrypt(&backend, &ring, u64::MAX).await.unwrap();
        let entry = format!("repos/{name}/.conf/config.json");
        let left = report.skipped.iter().find(|(key, _)| *key == entry);
        assert_eq!(left.map(|(_, reason)| *reason), Some(SkipReason::ExpiryClaimed));
    }
}

/// Its usual key is the directory that holds the deadline of the other one.
#[tokio::test]
async fn a_name_expires_next_to_the_same_one_with_json_after_it() {
    for length in [237, 241] {
        for same_deadline in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let backend = open(dir.path(), LocalEngine::Files);
            let name = format!("team/{}", "n".repeat(length));
            let longer = format!("{name}.json");
            create(&backend, &longer).await;
            create(&backend, &name).await;
            set(&backend, &longer, if same_deadline { 5 } else { FAR }).await;
            set(&backend, &name, FAR).await;
            assert_eq!(deadline(&backend, &name).await, Some(at(FAR)));
            set(&backend, &name, 5).await;
            assert_eq!(deadline(&backend, &name).await, Some(at(5)));

            let report = expire(&backend).await;
            assert_eq!(report.failures.len(), 0, "{report:?}");
            assert_eq!(report.expired, 1 + u64::from(same_deadline), "{report:?}");
            assert_eq!(value(&backend, &name).await, None);
            assert_eq!(value(&backend, &longer).await, (!same_deadline).then_some(1));
        }
    }
}
