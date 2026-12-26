//! What backup, restore and `reencrypt` do with a record of a later format: they copy
//! it as it is or refuse, and never drop what this version doesn't know of it.

use s3db::backup::{
    BackupOptions, BlobSource, Destination, OnExisting, RestoreOptions, Source, backup_blobs, backup_collection,
    restore_blobs, restore_collection,
};
use s3db::cipher::SALT_LEN;
use s3db::key_rotation::{KeyRing, SkipReason, get_or_create_keyring, reencrypt, rotate};
use s3db::ttl::set_expiry;
use s3db::{
    Backend, Blob, Cas, Cipher, Collection, ErrorKind, LocalBackend, LocalEngine, LocalParams, get_json, list_all_keys,
    put_json,
};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

const USERS: Collection = Collection::new("users");
const FILES: Blob = Blob::new("files");
const DEADLINE: &str = "users/.expiry-at/kept.json";
const CREATED: &str = "users/.created/kept.json";
const MANIFEST: &str = "files/a.json";

fn open(root: &Path) -> LocalBackend {
    LocalBackend::new(&LocalParams::new(
        root.to_string_lossy().into_owned(),
        LocalEngine::Redb,
    ))
}

fn cipher() -> Cipher {
    Cipher::derive("test passphrase", &[23u8; SALT_LEN]).unwrap()
}

async fn stored(backend: &LocalBackend, cipher: &Cipher, key: &str) -> Value {
    let (value, etag) = get_json::<Value>(backend, key, cipher).await.unwrap();
    assert!(etag.is_some(), "{key} is missing");
    value
}

/// Raises the format of the record at `key` and adds a field this version has never
/// heard of. Returns it as it is stored.
async fn make_newer(backend: &LocalBackend, cipher: &Cipher, key: &str) -> (Vec<u8>, Option<String>) {
    let mut record = stored(backend, cipher, key).await;
    record["format"] = json!(2);
    record["added_later"] = json!("x");
    let (_, etag) = backend.get(key).await.unwrap();
    let later = put_json(backend, key, &record, etag.as_deref(), cipher).await;
    assert_eq!(later.unwrap(), Cas::Ok);
    backend.get(key).await.unwrap()
}

/// Refused as what a newer version wrote, not as damage.
fn assert_config<T: std::fmt::Debug>(result: anyhow::Result<T>, what: &str) {
    let error = result.expect_err(what);
    assert_eq!(ErrorKind::of(&error), ErrorKind::Config, "{what}: {error:#}");
    assert!(
        format!("{error:#}").contains("newer version of s3db"),
        "{what}: {error:#}"
    );
}

async fn only_key(backend: &LocalBackend, prefix: &str) -> String {
    let keys = list_all_keys(backend, prefix).await.unwrap();
    let [key] = keys.try_into().unwrap();
    key
}

/// `kept` has a deadline and one archived version, `gone` is deleted.
async fn fill(backend: &LocalBackend, cipher: &Cipher) {
    for name in ["gone", "kept"] {
        assert_eq!(USERS.put(backend, cipher, name, &1u32, None).await.unwrap(), Cas::Ok);
    }
    let (_, etag) = USERS.get::<u32>(backend, cipher, "kept").await.unwrap();
    let put = USERS.put(backend, cipher, "kept", &2u32, etag.as_deref()).await;
    assert_eq!(put.unwrap(), Cas::Ok);
    let in_a_day = SystemTime::now() + Duration::from_secs(86_400);
    set_expiry(backend, cipher, &USERS, "kept", in_a_day).await.unwrap();
    USERS.delete(backend, cipher, "gone").await.unwrap();
}

/// The key of the record of each kind that `fill` leaves.
async fn record_key(backend: &LocalBackend, kind: &str) -> String {
    match kind {
        "deadline" => DEADLINE.into(),
        "creation time" => CREATED.into(),
        "tombstone" => only_key(backend, "users/.deleted/").await,
        _ => {
            let mut keys = list_all_keys(backend, "users/.history/kept/").await.unwrap();
            keys.retain(|key| key.ends_with(".meta.json"));
            let [key] = keys.try_into().unwrap();
            key
        }
    }
}

async fn back_up(live: &LocalBackend, cipher: &Cipher) -> anyhow::Result<()> {
    let taken = backup_collection(
        Source::new(live, cipher),
        Destination::new(live, cipher),
        &USERS,
        "daily",
        BackupOptions::default(),
    )
    .await;
    taken.map(drop)
}

async fn restore(from: &LocalBackend, into: &LocalBackend, cipher: &Cipher) -> anyhow::Result<()> {
    let restored = restore_collection(
        Source::new(from, cipher),
        Destination::new(into, cipher),
        &USERS,
        "daily",
        RestoreOptions::default().on_existing(OnExisting::Overwrite),
    )
    .await;
    restored.map(drop)
}

/// A backup without what the record means would pass for a whole one.
#[tokio::test]
async fn a_backup_of_a_newer_record_is_refused_and_not_finished() {
    for kind in ["tombstone", "deadline", "history time"] {
        let dir = tempfile::tempdir().unwrap();
        let (live, cipher) = (open(dir.path()), cipher());
        fill(&live, &cipher).await;
        let key = record_key(&live, kind).await;
        let before = make_newer(&live, &cipher, &key).await;

        assert_config(back_up(&live, &cipher).await, kind);

        assert_eq!(live.get(&key).await.unwrap(), before, "{kind}");
        let mut manifests = list_all_keys(&live, ".conf/backups/").await.unwrap();
        manifests.retain(|key| key.ends_with(".manifest.json"));
        assert_eq!(manifests, Vec::<String>::new(), "{kind}");
    }
}

#[tokio::test]
async fn a_backup_holding_a_newer_history_time_is_refused_before_anything_is_written() {
    let dir = tempfile::tempdir().unwrap();
    let (live, cipher) = (open(&dir.path().join("live")), cipher());
    fill(&live, &cipher).await;
    back_up(&live, &cipher).await.unwrap();
    let mut times = list_all_keys(&live, ".conf/backups/daily/users/.history/")
        .await
        .unwrap();
    times.retain(|key| key.ends_with(".meta.json") && key.contains("/kept/"));
    let [time] = times.try_into().unwrap();
    make_newer(&live, &cipher, &time).await;
    let fresh = open(&dir.path().join("fresh"));

    assert_config(restore(&live, &fresh, &cipher).await, "restore_collection");

    assert_eq!(list_all_keys(&fresh, "").await.unwrap(), Vec::<String>::new());
}

/// Restoring over a bucket that a later version has written to since.
#[tokio::test]
async fn a_restore_leaves_the_newer_records_of_its_destination() {
    for kind in ["tombstone", "deadline", "creation time", "history time"] {
        let dir = tempfile::tempdir().unwrap();
        let (live, cipher) = (open(dir.path()), cipher());
        for name in ["gone", "kept"] {
            assert_eq!(USERS.put(&live, &cipher, name, &1u32, None).await.unwrap(), Cas::Ok);
        }
        let (_, etag) = USERS.get::<u32>(&live, &cipher, "kept").await.unwrap();
        let put = USERS.put(&live, &cipher, "kept", &2u32, etag.as_deref()).await;
        assert_eq!(put.unwrap(), Cas::Ok);
        let in_a_day = SystemTime::now() + Duration::from_secs(86_400);
        set_expiry(&live, &cipher, &USERS, "kept", in_a_day).await.unwrap();
        back_up(&live, &cipher).await.unwrap();
        // Made after the backup, so the restore has it to undo.
        USERS.delete(&live, &cipher, "gone").await.unwrap();
        let key = record_key(&live, kind).await;
        let before = make_newer(&live, &cipher, &key).await;

        assert_config(restore(&live, &live, &cipher).await, kind);

        assert_eq!(live.get(&key).await.unwrap(), before, "{kind}");
    }
}

async fn back_up_blobs(backend: &Arc<LocalBackend>, cipher: &Arc<Cipher>) -> anyhow::Result<()> {
    let shared: Arc<dyn Backend> = backend.clone();
    let destination = Destination::new(backend.as_ref(), cipher);
    let taken = backup_blobs(BlobSource::new(&shared, cipher), destination, &FILES, "daily").await;
    taken.map(drop)
}

async fn restore_the_blobs(from: &Arc<LocalBackend>, into: &LocalBackend, cipher: &Arc<Cipher>) -> anyhow::Result<()> {
    let shared: Arc<dyn Backend> = from.clone();
    let restored = restore_blobs(
        BlobSource::new(&shared, cipher),
        Destination::new(into, cipher),
        &FILES,
        "daily",
        RestoreOptions::default().on_existing(OnExisting::Overwrite),
    )
    .await;
    restored.map(drop)
}

#[tokio::test]
async fn a_backup_of_a_blob_with_a_newer_manifest_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = (Arc::new(open(dir.path())), Arc::new(cipher()));
    assert_eq!(
        FILES.put(&*backend, &cipher, "a", b"body", None).await.unwrap(),
        Cas::Ok
    );
    let before = make_newer(&backend, &cipher, MANIFEST).await;

    assert_config(back_up_blobs(&backend, &cipher).await, "backup_blobs");

    assert_eq!(backend.get(MANIFEST).await.unwrap(), before);
    let mut manifests = list_all_keys(&*backend, ".conf/backups/").await.unwrap();
    manifests.retain(|key| key.ends_with(".manifest.json") && !key.contains(".blobs/"));
    assert_eq!(manifests, Vec::<String>::new());
}

#[tokio::test]
async fn a_restore_of_blobs_refuses_and_leaves_a_newer_manifest() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = (Arc::new(open(&dir.path().join("live"))), Arc::new(cipher()));
    assert_eq!(
        FILES.put(&*backend, &cipher, "a", b"body", None).await.unwrap(),
        Cas::Ok
    );
    back_up_blobs(&backend, &cipher).await.unwrap();

    // In the destination.
    let before = make_newer(&backend, &cipher, MANIFEST).await;
    assert_config(restore_the_blobs(&backend, &backend, &cipher).await, "over it");
    assert_eq!(backend.get(MANIFEST).await.unwrap(), before);

    // In the backup, with a destination that has nothing.
    let mut held = list_all_keys(&*backend, ".conf/backups/daily.blobs/").await.unwrap();
    if held.is_empty() {
        held = list_all_keys(&*backend, ".conf/backups/daily/").await.unwrap();
    }
    held.retain(|key| key.ends_with("/a.json"));
    let [manifest] = held.try_into().unwrap();
    make_newer(&backend, &cipher, &manifest).await;
    let fresh = open(&dir.path().join("fresh"));
    assert_config(restore_the_blobs(&backend, &fresh, &cipher).await, "from it");
    assert_eq!(list_all_keys(&fresh, "").await.unwrap(), Vec::<String>::new());
}

/// A bucket filled under one key, with a second one active.
async fn rotated(backend: &LocalBackend) -> (KeyRing, Cipher) {
    let mut ring = get_or_create_keyring(backend, "p1", &HashMap::new()).await.unwrap();
    let old = ring.cipher().unwrap();
    fill(backend, &old).await;
    assert_eq!(FILES.put(backend, &old, "a", b"body", None).await.unwrap(), Cas::Ok);
    rotate(backend, &mut ring, "p2").await.unwrap();
    (ring, old)
}

/// Rewriting seals the same bytes again, so nothing of the record is lost.
#[tokio::test]
async fn reencrypt_keeps_all_of_a_newer_record() {
    for key in [CREATED, DEADLINE, MANIFEST, "history time"] {
        let dir = tempfile::tempdir().unwrap();
        let backend = open(dir.path());
        let (ring, old) = rotated(&backend).await;
        let key = match key {
            "history time" => record_key(&backend, key).await,
            key => key.to_string(),
        };
        let (before, _) = make_newer(&backend, &old, &key).await;

        let report = reencrypt(&backend, &ring, u64::MAX).await.unwrap();

        assert!(report.is_complete(), "{key}: {report:?}");
        let (after, _) = backend.get(&key).await.unwrap();
        let new = ring.active_only();
        assert_eq!(
            new.open(&key, &after).unwrap(),
            old.open(&key, &before).unwrap(),
            "{key}"
        );
    }
}

/// These say what may be rewritten, which this version can't tell from a later one.
#[tokio::test]
async fn reencrypt_refuses_over_a_newer_record_it_would_have_to_understand() {
    const TXN: &str = ".conf/txn/0123456789abcdef.json";
    const UPDATE: &str = ".conf/txn-update/0123456789abcdef.json";
    const LOCK: &str = ".conf/txn-update/.locks/dXNlcnMvYS5qc29u.json";
    const ABORTED: &str = ".conf/txn-aborted/0123456789abcdef.json";
    for kind in ["tombstone", TXN, UPDATE, LOCK, ABORTED] {
        let dir = tempfile::tempdir().unwrap();
        let backend = open(dir.path());
        let (ring, old) = rotated(&backend).await;
        let key = if kind == "tombstone" {
            record_key(&backend, kind).await
        } else {
            let record = json!({"txn_id": "0123456789abcdef", "ops": [], "writes": []});
            assert_eq!(put_json(&backend, kind, &record, None, &old).await.unwrap(), Cas::Ok);
            kind.to_string()
        };
        let before = make_newer(&backend, &old, &key).await;
        let entry = backend.get("users/kept.json").await.unwrap();

        assert_config(reencrypt(&backend, &ring, u64::MAX).await, &key);

        assert_eq!(backend.get(&key).await.unwrap(), before, "{key}");
        assert_eq!(backend.get("users/kept.json").await.unwrap(), entry, "{key}");
    }
}

/// Its holder may still be writing: it can't be told whether it has expired.
#[tokio::test]
async fn reencrypt_leaves_a_newer_writer_lease_as_held() {
    const LEASE: &str = "tables/t/WRITER-LEASE.json";
    let dir = tempfile::tempdir().unwrap();
    let backend = open(dir.path());
    let (ring, old) = rotated(&backend).await;
    let lease = json!({"holder_id": "h", "acquired_at_ms": 1, "renewed_at_ms": 1, "ttl_ms": 1});
    assert_eq!(put_json(&backend, LEASE, &lease, None, &old).await.unwrap(), Cas::Ok);
    let before = make_newer(&backend, &old, LEASE).await;

    let report = reencrypt(&backend, &ring, u64::MAX).await.unwrap();

    assert_eq!(report.skipped, [(LEASE.to_string(), SkipReason::HeldLease)]);
    assert_eq!(backend.get(LEASE).await.unwrap(), before);
}
