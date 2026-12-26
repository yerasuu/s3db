//! Creation times and expiry deadlines through a backup and its restore.

use s3db::backup::{
    BackupOptions, Destination, OnExisting, RestoreOptions, Source, backup_collection, restore_collection,
};
use s3db::ttl::{clear_expiry, expire_due, expiry_of, set_expiry};
use s3db::{
    Backend, BackupManifest, Cas, Cipher, CipherAlgorithm, Collection, ExpiryConfig, LocalBackend, LocalEngine,
    LocalParams, RestorePhase, list_all_keys, put_json,
};
use serde_json::json;
use std::path::Path;
use std::time::{Duration, UNIX_EPOCH};

const USERS: Collection = Collection::new("users");
const HOUR: u64 = 3_600_000;

fn local(root: &Path) -> LocalBackend {
    LocalBackend::new(&LocalParams::new(
        root.to_string_lossy().into_owned(),
        LocalEngine::Redb,
    ))
}

fn cipher() -> Cipher {
    Cipher::from_key(&[7; 32], CipherAlgorithm::default())
}

async fn create(backend: &dyn Backend, name: &str, value: u32) {
    let cas = USERS.put(backend, &cipher(), name, &value, None).await;
    assert_eq!(cas.unwrap(), Cas::Ok);
}

async fn expire_at(backend: &dyn Backend, name: &str, at: u64) {
    let at = UNIX_EPOCH + Duration::from_millis(at);
    set_expiry(backend, &cipher(), &USERS, name, at).await.unwrap();
}

async fn deadline(backend: &dyn Backend, name: &str) -> Option<u64> {
    let at = expiry_of(backend, &cipher(), &USERS, name).await.unwrap()?;
    Some(at.duration_since(UNIX_EPOCH).unwrap().as_millis() as u64)
}

async fn created(backend: &dyn Backend, name: &str) -> Option<u64> {
    USERS.created_at(backend, &cipher(), name).await.unwrap()
}

async fn value(backend: &dyn Backend, name: &str) -> Option<u32> {
    USERS.get(backend, &cipher(), name).await.unwrap().0
}

async fn back_up(from: &dyn Backend, to: &dyn Backend) -> BackupManifest {
    backup_collection(
        Source::new(from, &cipher()),
        Destination::new(to, &cipher()),
        &USERS,
        "daily",
        BackupOptions::default(),
    )
    .await
    .unwrap()
}

async fn restore(backup: &dyn Backend, to: &dyn Backend) -> anyhow::Result<BackupManifest> {
    restore_collection(
        Source::new(backup, &cipher()),
        Destination::new(to, &cipher()),
        &USERS,
        "daily",
        RestoreOptions::default().on_existing(OnExisting::Overwrite),
    )
    .await
    .map(|report| report.manifest)
}

/// How many entries a sweep at `now` deletes.
async fn sweep(backend: &dyn Backend, now: u64) -> u64 {
    let now = UNIX_EPOCH + Duration::from_millis(now);
    let report = expire_due(backend, &cipher(), &USERS, now, &ExpiryConfig::default()).await;
    report.unwrap().expired
}

/// Writes `body` at `key` over whatever is there.
async fn overwrite(backend: &dyn Backend, key: &str, body: &[u8]) {
    let (_, etag) = backend.get(key).await.unwrap();
    let cas = backend.put_cas(key, body.to_vec(), etag.as_deref()).await;
    assert_eq!(cas.unwrap(), Cas::Ok);
}

fn now_ms() -> u64 {
    let since = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
    since.unwrap().as_millis() as u64
}

/// `kept` and `gone` have both times, and `gone` is deleted; `plain` has none.
async fn bucket(root: &Path) -> (LocalBackend, u64) {
    let backend = local(root);
    let at = now_ms() + HOUR;
    for name in ["gone", "kept"] {
        create(&backend, name, 1).await;
        expire_at(&backend, name, at).await;
    }
    USERS.delete(&backend, &cipher(), "gone").await.unwrap();
    let cas = USERS
        .without_history()
        .put(&backend, &cipher(), "plain", &1u32, None)
        .await;
    assert_eq!(cas.unwrap(), Cas::Ok);
    // So that a time recorded by the restore can't pass for the original.
    tokio::time::sleep(Duration::from_millis(5)).await;
    (backend, at)
}

#[tokio::test]
async fn both_times_come_back_in_a_new_bucket() {
    let dir = tempfile::tempdir().unwrap();
    let (live, at) = bucket(&dir.path().join("live")).await;
    let backup = local(&dir.path().join("backup"));
    let backup_cipher = Cipher::from_key(&[8; 32], CipherAlgorithm::default());
    let manifest = backup_collection(
        Source::new(&live, &cipher()),
        Destination::new(&backup, &backup_cipher),
        &USERS,
        "daily",
        BackupOptions::default(),
    )
    .await
    .unwrap();
    assert!(manifest.includes_times);
    assert_eq!((manifest.creation_times, manifest.expiry_deadlines), (2, 2));

    let fresh = local(&dir.path().join("fresh"));
    for _ in 0..2 {
        restore_collection(
            Source::new(&backup, &backup_cipher),
            Destination::new(&fresh, &cipher()),
            &USERS,
            "daily",
            RestoreOptions::default().on_existing(OnExisting::Overwrite),
        )
        .await
        .unwrap();
        for name in ["gone", "kept"] {
            assert_eq!(created(&fresh, name).await, created(&live, name).await, "{name}");
            assert_eq!(deadline(&fresh, name).await, Some(at), "{name}");
        }
        assert_eq!(
            (created(&fresh, "plain").await, deadline(&fresh, "plain").await),
            (None, None)
        );
    }

    USERS.restore::<u32>(&fresh, &cipher(), "gone").await.unwrap();
    assert_eq!(created(&fresh, "gone").await, created(&live, "gone").await);
    assert_eq!(sweep(&fresh, at - 1).await, 0);
    assert_eq!(sweep(&fresh, at).await, 2);
    assert_eq!(USERS.list_names(&fresh).await.unwrap(), ["plain"]);
}

#[tokio::test]
async fn a_restored_entry_gets_the_deadline_of_the_backup_and_others_keep_theirs() {
    let dir = tempfile::tempdir().unwrap();
    let (live, at) = bucket(dir.path()).await;
    back_up(&live, &live).await;
    expire_at(&live, "kept", at - 1_000).await;
    expire_at(&live, "plain", at - 1_000).await;
    create(&live, "new", 2).await;
    expire_at(&live, "new", at + 1_000).await;
    // Used again after its delete, this time to stay.
    create(&live, "gone", 2).await;
    clear_expiry(&live, &cipher(), &USERS, "gone").await.unwrap();

    restore(&live, &live).await.unwrap();

    assert_eq!(deadline(&live, "kept").await, Some(at));
    assert_eq!(deadline(&live, "plain").await, None);
    assert_eq!(deadline(&live, "new").await, Some(at + 1_000));
    assert_eq!(deadline(&live, "gone").await, None);
    assert_eq!(sweep(&live, at + 1_000).await, 2);
    assert_eq!(USERS.list_names(&live).await.unwrap(), ["gone", "plain"]);
}

/// It still counts for an entry of the backup. For a name without one it could
/// only hit whatever is created there next.
#[tokio::test]
async fn a_deadline_that_has_passed_comes_back_only_with_its_entry() {
    let dir = tempfile::tempdir().unwrap();
    let live = local(&dir.path().join("live"));
    for name in ["gone", "kept"] {
        create(&live, name, 1).await;
        expire_at(&live, name, 1_000).await;
    }
    USERS.delete(&live, &cipher(), "gone").await.unwrap();
    back_up(&live, &live).await;

    let fresh = local(&dir.path().join("fresh"));
    restore(&live, &fresh).await.unwrap();

    assert_eq!(deadline(&fresh, "gone").await, None);
    assert_eq!(value(&fresh, "kept").await, Some(1));
    create(&fresh, "gone", 2).await;
    assert_eq!(sweep(&fresh, 2_000).await, 1);
    assert_eq!(USERS.list_names(&fresh).await.unwrap(), ["gone"]);
}

#[tokio::test]
async fn damaged_times_in_the_destination_are_replaced() {
    let dir = tempfile::tempdir().unwrap();
    let (live, at) = bucket(dir.path()).await;
    let first = created(&live, "kept").await;
    back_up(&live, &live).await;
    for key in [
        "users/.created/kept.json",
        "users/.expiry-at/kept.json",
        "users/.created/plain.json",
        "users/.expiry-at/plain.json",
    ] {
        overwrite(&live, key, b"damaged").await;
    }

    restore(&live, &live).await.unwrap();

    assert_eq!(
        (created(&live, "kept").await, deadline(&live, "kept").await),
        (first, Some(at))
    );
    assert_eq!(deadline(&live, "plain").await, None);
}

#[tokio::test]
async fn a_damaged_time_in_the_collection_fails_the_backup() {
    for key in ["users/.created/kept.json", "users/.expiry-at/kept.json"] {
        let dir = tempfile::tempdir().unwrap();
        let (live, _) = bucket(dir.path()).await;
        overwrite(&live, key, b"damaged").await;
        let run = async || {
            backup_collection(
                Source::new(&live, &cipher()),
                Destination::new(&live, &cipher()),
                &USERS,
                "daily",
                BackupOptions::default(),
            )
            .await
        };
        let error = run().await.unwrap_err();
        assert!(format!("{error:#}").contains(key), "{error:#}");
        live.delete(key).await.unwrap().ensure_complete().unwrap();
        run().await.unwrap();
    }
}

#[tokio::test]
async fn a_backup_with_a_time_missing_or_damaged_changes_nothing() {
    for record in [
        ".created/kept.json",
        ".created/gone.json",
        ".expiry-at/kept.json",
        ".expiry-at/gone.json",
    ] {
        // The last one opens and isn't a time.
        for damage in ["missing", "damaged", "invalid"] {
            let dir = tempfile::tempdir().unwrap();
            let (live, _) = bucket(&dir.path().join("live")).await;
            back_up(&live, &live).await;
            let key = format!(".conf/backups/daily/users/{record}");
            match damage {
                "damaged" => overwrite(&live, &key, b"damaged").await,
                _ => {
                    live.delete(&key).await.unwrap().ensure_complete().unwrap();
                }
            }
            if damage == "invalid" {
                assert_eq!(
                    put_json(&live, &key, &"not a time", None, &cipher()).await.unwrap(),
                    Cas::Ok
                );
            }

            let fresh = local(&dir.path().join("fresh"));
            assert!(restore(&live, &fresh).await.is_err(), "{record} {damage}");
            let written = list_all_keys(&fresh, "users/").await.unwrap();
            assert_eq!(written, Vec::<String>::new(), "{record} {damage}");
        }
    }
}

/// Turns the backup into what an older version would have left: no times, and a
/// manifest without `unknown` fields.
async fn age(backup: &dyn Backend, manifest: &BackupManifest, unknown: &[&str]) {
    let at = ".conf/backups/daily/users";
    for records in [".created", ".expiry-at"] {
        for key in list_all_keys(backup, &format!("{at}/{records}/")).await.unwrap() {
            backup.delete(&key).await.unwrap().ensure_complete().unwrap();
        }
    }
    let mut old = serde_json::to_value(manifest).unwrap();
    for field in unknown {
        assert!(old.as_object_mut().unwrap().remove(*field).is_some(), "{field}");
    }
    let key = format!("{at}.manifest.json");
    let (_, etag) = backup.get(&key).await.unwrap();
    let cas = put_json(backup, &key, &old, etag.as_deref(), &cipher()).await;
    assert_eq!(cas.unwrap(), Cas::Ok);
}

#[tokio::test]
async fn a_backup_from_before_times_were_included_leaves_those_there_are() {
    const TIMES: [&str; 3] = ["includes_times", "creation_times", "expiry_deadlines"];
    const HISTORY: [&str; 2] = ["includes_history", "history_objects"];
    for with_history in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let (live, at) = bucket(&dir.path().join("live")).await;
        let backup = local(&dir.path().join("backup"));
        let manifest = back_up(&live, &backup).await;
        let mut unknown = TIMES.to_vec();
        if !with_history {
            unknown.extend(HISTORY);
            for key in list_all_keys(&backup, ".conf/backups/daily/users/.history/")
                .await
                .unwrap()
            {
                backup.delete(&key).await.unwrap().ensure_complete().unwrap();
            }
        }
        age(&backup, &manifest, &unknown).await;

        let first = created(&live, "kept").await;
        assert!(!restore(&backup, &live).await.unwrap().includes_times);
        assert_eq!(
            (created(&live, "kept").await, deadline(&live, "kept").await),
            (first, Some(at))
        );

        let fresh = local(&dir.path().join("fresh"));
        restore(&backup, &fresh).await.unwrap();
        assert_eq!(USERS.list_names(&fresh).await.unwrap(), ["kept", "plain"]);
        assert_eq!(USERS.list_tombstones(&fresh, &cipher()).await.unwrap().len(), 1);
        assert_eq!(
            (created(&fresh, "kept").await, deadline(&fresh, "kept").await),
            (None, None)
        );
    }
}

/// v0.6.3 restored `kept` without its times and died.
#[tokio::test]
async fn a_restore_begun_by_an_older_version_brings_the_times_back_too() {
    let dir = tempfile::tempdir().unwrap();
    let (live, at) = bucket(&dir.path().join("live")).await;
    back_up(&live, &live).await;
    let fresh = local(&dir.path().join("fresh"));
    let cas = USERS.put(&fresh, &cipher(), "kept", &1u32, None).await;
    assert_eq!(cas.unwrap(), Cas::Ok);
    let progress = json!({
        "backup_id": "daily",
        "started_at_ms": 1,
        "phase": RestorePhase::Entities,
        "last_name": "kept",
        "last_key": null,
        "entities_restored": 1,
        "tombstones_restored": 0,
    });
    assert_eq!(
        put_json(&fresh, "users/.restore.json", &progress, None, &cipher())
            .await
            .unwrap(),
        Cas::Ok
    );

    restore(&live, &fresh).await.unwrap();

    for name in ["gone", "kept"] {
        assert_eq!(created(&fresh, name).await, created(&live, name).await, "{name}");
        assert_eq!(deadline(&fresh, name).await, Some(at), "{name}");
    }
    assert_eq!(value(&fresh, "plain").await, Some(1));
}
