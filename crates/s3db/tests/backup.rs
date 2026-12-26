//! What a backup id keeps apart: runs of the same collection, and collections
//! whose prefixes nest.

use anyhow::{Result, bail};
use s3db::ErrorKind;
use s3db::backup::{
    BackupOptions, BlobSource, Destination, OnExisting, RestoreOptions, Source, abandon_restore, backup_blobs,
    backup_collection, restore_blobs, restore_collection,
};
use s3db::ttl::{expiry_of, set_expiry};
use s3db::{
    Backend, BackupConsistency, BackupKind, Blob, Cas, Cipher, CipherAlgorithm, Collection, DeleteOutcome,
    LocalBackend, LocalEngine, LocalParams, RestorePhase, get_json, list_all_keys, put_json,
};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, UNIX_EPOCH};

/// A backend that refuses every write once `writes_left` runs out.
#[derive(Debug)]
struct Dying {
    inner: LocalBackend,
    writes_left: AtomicUsize,
}

#[async_trait::async_trait]
impl Backend for Dying {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.inner.get(key).await
    }
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        let left = self.writes_left.load(Ordering::SeqCst);
        if left == 0 {
            bail!("no writes left for {key}");
        }
        self.writes_left.store(left - 1, Ordering::SeqCst);
        self.inner.put_cas(key, body, expected_etag).await
    }
    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        self.inner.delete(key).await
    }
    async fn delete_cas(&self, key: &str, expected_etag: &str) -> Result<Cas> {
        self.inner.delete_cas(key, expected_etag).await
    }
    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        self.inner.delete_many(keys).await
    }
    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        self.inner.list_prefix(prefix).await
    }
    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.inner.get_range(key, offset, len).await
    }
    #[cfg(feature = "streaming")]
    async fn put_stream(&self, key: &str, source: &Path) -> Result<()> {
        self.inner.put_stream(key, source).await
    }
    #[cfg(feature = "streaming")]
    async fn get_stream(&self, key: &str, dest: &Path) -> Result<()> {
        self.inner.get_stream(key, dest).await
    }
}

fn local(root: &Path) -> LocalBackend {
    LocalBackend::new(&LocalParams::new(
        root.to_string_lossy().into_owned(),
        LocalEngine::Redb,
    ))
}

fn cipher() -> Cipher {
    Cipher::from_key(&[7; 32], CipherAlgorithm::default())
}

/// For a destination that isn't empty.
fn overwriting() -> RestoreOptions {
    RestoreOptions::default().on_existing(OnExisting::Overwrite)
}

async fn put(backend: &dyn Backend, collection: &Collection, name: &str, value: u32) {
    let (_, etag) = backend.get(&collection.key(name).unwrap()).await.unwrap();
    let cas = collection.put(backend, &cipher(), name, &value, etag.as_deref()).await;
    assert_eq!(cas.unwrap(), Cas::Ok);
}

/// Every entry of `collection`, by name.
async fn entries(backend: &dyn Backend, collection: &Collection) -> Vec<(String, u32)> {
    let mut entries = Vec::new();
    for name in collection.list_names(backend).await.unwrap() {
        let (value, _) = collection.get::<u32>(backend, &cipher(), &name).await.unwrap();
        entries.push((name, value.unwrap()));
    }
    entries
}

async fn back_up(from: &dyn Backend, to: &dyn Backend, collection: &Collection) -> Result<usize> {
    let manifest = backup_collection(
        Source::new(from, &cipher()),
        Destination::new(to, &cipher()),
        collection,
        "daily",
        BackupOptions::default(),
    )
    .await?;
    Ok(manifest.entity_count)
}

/// What restoring `collection` into an empty bucket gives.
async fn restored(backup: &dyn Backend, collection: &Collection) -> Vec<(String, u32)> {
    let dir = tempfile::tempdir().unwrap();
    let fresh = local(dir.path());
    restore_collection(
        Source::new(backup, &cipher()),
        Destination::new(&fresh, &cipher()),
        collection,
        "daily",
        RestoreOptions::default(),
    )
    .await
    .unwrap();
    entries(&fresh, collection).await
}

fn named(entries: &[(&str, u32)]) -> Vec<(String, u32)> {
    entries.iter().map(|(name, value)| (name.to_string(), *value)).collect()
}

const USERS: Collection = Collection::new("users");

#[tokio::test]
async fn a_finished_backup_is_not_written_to_again() {
    let dir = tempfile::tempdir().unwrap();
    let (live, backup) = (local(&dir.path().join("live")), local(&dir.path().join("backup")));
    put(&live, &USERS, "a", 1).await;
    assert_eq!(back_up(&live, &backup, &USERS).await.unwrap(), 1);

    put(&live, &USERS, "a", 2).await;
    put(&live, &USERS, "b", 2).await;
    let error = back_up(&live, &backup, &USERS).await.unwrap_err();
    assert!(error.to_string().contains("daily"), "{error}");
    assert_eq!(ErrorKind::of(&error), ErrorKind::Conflict, "{:#}", error);

    assert_eq!(restored(&backup, &USERS).await, named(&[("a", 1)]));
}

/// The first run dies after its first write; by the second one that entry
/// has changed.
#[tokio::test]
async fn an_interrupted_backup_run_again_holds_the_current_values() {
    let dir = tempfile::tempdir().unwrap();
    let live = local(&dir.path().join("live"));
    let backup = Dying {
        inner: local(&dir.path().join("backup")),
        writes_left: AtomicUsize::new(1),
    };
    put(&live, &USERS, "a", 1).await;
    put(&live, &USERS, "b", 1).await;
    assert!(back_up(&live, &backup, &USERS).await.is_err());
    let copied = list_all_keys(&backup, "").await.unwrap();
    assert_eq!(copied, [".conf/backups/daily/users/a.json"]);

    backup.writes_left.store(usize::MAX, Ordering::SeqCst);
    put(&live, &USERS, "a", 2).await;
    assert_eq!(back_up(&live, &backup, &USERS).await.unwrap(), 2);

    assert_eq!(restored(&backup, &USERS).await, named(&[("a", 2), ("b", 1)]));
}

/// Finishing it would produce a backup whose restore never adds up.
#[tokio::test]
async fn an_interrupted_backup_holding_a_deleted_entry_is_not_finished() {
    let dir = tempfile::tempdir().unwrap();
    let live = local(&dir.path().join("live"));
    let backup = Dying {
        inner: local(&dir.path().join("backup")),
        writes_left: AtomicUsize::new(1),
    };
    put(&live, &USERS, "a", 1).await;
    put(&live, &USERS, "b", 1).await;
    assert!(back_up(&live, &backup, &USERS).await.is_err());
    let copied = list_all_keys(&backup, "").await.unwrap();
    assert_eq!(copied, [".conf/backups/daily/users/a.json"]);

    backup.writes_left.store(usize::MAX, Ordering::SeqCst);
    live.delete(&USERS.key("a").unwrap())
        .await
        .unwrap()
        .ensure_complete()
        .unwrap();
    let error = back_up(&live, &backup, &USERS).await.unwrap_err();
    assert!(error.to_string().contains("users/a.json"), "{error}");
}

/// Losing an object of the backup, or damaging one, is found out before the
/// destination is touched, and another backup can still be restored.
#[tokio::test]
async fn an_unusable_backup_changes_nothing_and_blocks_nothing() {
    let dir = tempfile::tempdir().unwrap();
    for (case, object) in [
        ("entity", "users/b.json"),
        ("tombstone", "users/.deleted/"),
        ("history", "users/.history/"),
    ] {
        for damaged in [false, true] {
            let live = local(&dir.path().join(format!("{case}-{damaged}")));
            for name in ["a", "b", "gone"] {
                put(&live, &USERS, name, 1).await;
            }
            USERS.delete(&live, &cipher(), "gone").await.unwrap();
            for id in ["bad", "good"] {
                backup_collection(
                    Source::new(&live, &cipher()),
                    Destination::new(&live, &cipher()),
                    &USERS,
                    id,
                    BackupOptions::default(),
                )
                .await
                .unwrap();
            }
            let found = list_all_keys(&live, &format!(".conf/backups/bad/{object}")).await;
            let object = found.unwrap().remove(0);
            let (mut body, etag) = live.get(&object).await.unwrap();
            if damaged {
                *body.last_mut().unwrap() ^= 1;
                assert_eq!(live.put_cas(&object, body, etag.as_deref()).await.unwrap(), Cas::Ok);
            } else {
                live.delete(&object).await.unwrap().ensure_complete().unwrap();
            }
            put(&live, &USERS, "a", 2).await;

            let bad = restore_collection(
                Source::new(&live, &cipher()),
                Destination::new(&live, &cipher()),
                &USERS,
                "bad",
                overwriting(),
            )
            .await;
            assert!(bad.is_err(), "{case}, damaged: {damaged}");
            assert_eq!(entries(&live, &USERS).await, named(&[("a", 2), ("b", 1)]), "{case}");

            restore_collection(
                Source::new(&live, &cipher()),
                Destination::new(&live, &cipher()),
                &USERS,
                "good",
                overwriting(),
            )
            .await
            .unwrap();
            assert_eq!(entries(&live, &USERS).await, named(&[("a", 1), ("b", 1)]), "{case}");
        }
    }
}

#[tokio::test]
async fn an_entry_created_again_after_the_backup_gets_no_tombstone() {
    let dir = tempfile::tempdir().unwrap();
    let live = local(dir.path());
    for name in ["again", "gone"] {
        put(&live, &USERS, name, 1).await;
        USERS.delete(&live, &cipher(), name).await.unwrap();
    }
    back_up(&live, &live, &USERS).await.unwrap();
    put(&live, &USERS, "again", 2).await;
    for name in ["again", "gone"] {
        USERS.forget_tombstone(&live, &cipher(), name).await.unwrap();
    }

    restore_collection(
        Source::new(&live, &cipher()),
        Destination::new(&live, &cipher()),
        &USERS,
        "daily",
        overwriting(),
    )
    .await
    .unwrap();

    assert_eq!(entries(&live, &USERS).await, named(&[("again", 2)]));
    let tombstones = USERS.list_tombstones(&live, &cipher()).await.unwrap();
    let names: Vec<_> = tombstones.into_iter().map(|(name, _)| name).collect();
    assert_eq!(names, ["gone"]);
}

/// Only the tombstone that contradicts the restore goes: one from before the
/// backup was there next to the live entry already, and one that doesn't open
/// can't be told from it, but doesn't stop the restore either.
#[tokio::test]
async fn a_restored_entry_loses_the_tombstone_of_a_later_delete() {
    let dir = tempfile::tempdir().unwrap();
    let live = local(dir.path());
    put(&live, &USERS, "earlier", 1).await;
    USERS.delete(&live, &cipher(), "earlier").await.unwrap();
    for (name, value) in [("damaged", 1), ("earlier", 2), ("later", 3)] {
        put(&live, &USERS, name, value).await;
    }
    // The times that tell them apart are in milliseconds.
    tokio::time::sleep(Duration::from_millis(5)).await;
    back_up(&live, &live, &USERS).await.unwrap();
    put(&live, &USERS, "later", 4).await;
    for name in ["damaged", "later"] {
        USERS.delete(&live, &cipher(), name).await.unwrap();
    }
    let mut of_names = Vec::new();
    for key in list_all_keys(&live, "users/.deleted/").await.unwrap() {
        let (tombstone, etag) = get_json::<serde_json::Value>(&live, &key, &cipher()).await.unwrap();
        of_names.push((tombstone["name"].as_str().unwrap().to_string(), key, etag));
    }
    of_names.sort();
    let (_, damaged, etag) = &of_names[0];
    assert_eq!(
        live.put_cas(damaged, b"damaged".to_vec(), etag.as_deref())
            .await
            .unwrap(),
        Cas::Ok
    );

    restore_collection(
        Source::new(&live, &cipher()),
        Destination::new(&live, &cipher()),
        &USERS,
        "daily",
        overwriting(),
    )
    .await
    .unwrap();

    assert_eq!(
        entries(&live, &USERS).await,
        named(&[("damaged", 1), ("earlier", 2), ("later", 3)])
    );
    let mut left = vec![damaged.clone(), of_names[1].1.clone()];
    left.sort();
    assert_eq!(list_all_keys(&live, "users/.deleted/").await.unwrap(), left);
    let mut archived = Vec::new();
    for version in USERS.list_versions(&live, "later").await.unwrap() {
        let value = USERS.get_version::<u32>(&live, &cipher(), "later", &version).await;
        archived.push(value.unwrap().unwrap());
    }
    archived.sort_unstable();
    assert_eq!(archived, [3, 4], "the one overwritten and the one deleted");
}

/// `kept` overwritten twice and `gone` deleted, in a new bucket.
async fn with_history(root: &Path) -> LocalBackend {
    let backend = local(root);
    for (name, values) in [("kept", 1..=3u32), ("gone", 4..=5)] {
        for value in values {
            let (_, etag) = backend.get(&USERS.key(name).unwrap()).await.unwrap();
            let cas = USERS.put(&backend, &cipher(), name, &value, etag.as_deref()).await;
            assert_eq!(cas.unwrap(), Cas::Ok);
        }
    }
    USERS.delete(&backend, &cipher(), "gone").await.unwrap();
    backend
}

/// Every archived version of `with_history`'s entries: name, version, value and
/// when it was archived.
async fn history(backend: &dyn Backend) -> Vec<(&'static str, String, u32, Option<u64>)> {
    let mut history = Vec::new();
    for name in ["gone", "kept"] {
        for version in USERS.list_versions(backend, name).await.unwrap() {
            let value = USERS.get_version(backend, &cipher(), name, &version).await.unwrap();
            let archived_at = USERS.version_timestamp(backend, &cipher(), name, &version).await;
            history.push((name, version, value.unwrap(), archived_at.unwrap()));
        }
    }
    history
}

#[tokio::test]
async fn archived_versions_come_back_in_a_bucket_that_never_had_them() {
    let dir = tempfile::tempdir().unwrap();
    let live = with_history(&dir.path().join("live")).await;
    let expected = history(&live).await;
    assert_eq!(expected.len(), 4);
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
    assert!(manifest.includes_history);
    assert_eq!(manifest.history_objects, 8, "four versions and their timestamps");

    let fresh = local(&dir.path().join("fresh"));
    // The second time there is nothing left to add.
    for _ in 0..2 {
        restore_collection(
            Source::new(&backup, &backup_cipher),
            Destination::new(&fresh, &cipher()),
            &USERS,
            "daily",
            overwriting(),
        )
        .await
        .unwrap();
        assert_eq!(history(&fresh).await, expected);
    }
    USERS.restore::<u32>(&fresh, &cipher(), "gone").await.unwrap();
    assert_eq!(entries(&fresh, &USERS).await, named(&[("gone", 5), ("kept", 3)]));
}

/// Etags of two buckets can be the same: up to 0.6.3 the `local` engines
/// counted from 1.
#[tokio::test]
async fn a_restored_version_does_not_replace_another_with_its_etag() {
    let dir = tempfile::tempdir().unwrap();
    let live = with_history(&dir.path().join("live")).await;
    let backup = local(&dir.path().join("backup"));
    back_up(&live, &backup, &USERS).await.unwrap();
    let deleted = USERS.list_tombstones(&live, &cipher()).await.unwrap().remove(0).1;
    let etag = deleted.restore_etag.unwrap();
    let other = local(&dir.path().join("other"));
    let archive = format!("users/.history/gone/{etag}.json");
    assert_eq!(
        put_json(&other, &archive, &77u32, None, &cipher()).await.unwrap(),
        Cas::Ok
    );

    restore_collection(
        Source::new(&backup, &cipher()),
        Destination::new(&other, &cipher()),
        &USERS,
        "daily",
        RestoreOptions::default(),
    )
    .await
    .unwrap();

    let version = async |version: &str| {
        USERS
            .get_version::<u32>(&other, &cipher(), "gone", version)
            .await
            .unwrap()
    };
    assert_eq!(version(&etag).await, Some(77));
    assert_eq!(version(&format!("{etag}.2")).await, Some(5));
    USERS.restore::<u32>(&other, &cipher(), "gone").await.unwrap();
    assert_eq!(entries(&other, &USERS).await, named(&[("gone", 5), ("kept", 3)]));
}

/// Cut off after every possible number of writes, then run again.
#[tokio::test]
async fn an_interrupted_restore_run_again_brings_everything_back() {
    let dir = tempfile::tempdir().unwrap();
    let live = with_history(&dir.path().join("live")).await;
    let expected = history(&live).await;
    let far = UNIX_EPOCH + Duration::from_secs(1 << 33);
    for name in ["gone", "kept"] {
        set_expiry(&live, &cipher(), &USERS, name, far).await.unwrap();
    }
    let times = async |backend: &dyn Backend, name: &str| {
        let created_at = USERS.created_at(backend, &cipher(), name).await.unwrap();
        let expires_at = expiry_of(backend, &cipher(), &USERS, name).await.unwrap();
        (created_at.unwrap(), expires_at.unwrap())
    };
    let backup = local(&dir.path().join("backup"));
    back_up(&live, &backup, &USERS).await.unwrap();

    let mut writes = 0;
    loop {
        let fresh = Dying {
            inner: local(&dir.path().join(format!("fresh-{writes}"))),
            writes_left: AtomicUsize::new(writes),
        };
        let (cipher, users) = (cipher(), USERS);
        let restore = || {
            restore_collection(
                Source::new(&backup, &cipher),
                Destination::new(&fresh, &cipher),
                &users,
                "daily",
                RestoreOptions::default(),
            )
        };
        let finished = restore().await.is_ok();
        if !finished {
            fresh.writes_left.store(usize::MAX, Ordering::SeqCst);
            restore().await.unwrap();
        }
        assert_eq!(history(&fresh).await, expected, "after {writes} writes");
        for name in ["gone", "kept"] {
            let expected = times(&live, name).await;
            assert_eq!(times(&fresh, name).await, expected, "{name} after {writes} writes");
        }
        assert_eq!(entries(&fresh, &USERS).await, named(&[("kept", 3)]));
        assert_eq!(USERS.list_tombstones(&fresh, &cipher).await.unwrap().len(), 1);
        if finished {
            break;
        }
        writes += 1;
    }
    assert!(writes > 8, "a write per version and timestamp at least");
}

/// Likewise with entries that the backup has at a key without their name.
#[tokio::test]
async fn an_interrupted_restore_of_long_names_run_again_brings_everything_back() {
    const REPOS: Collection = Collection::new_with_suffix("repos", "/.conf/config.json");
    let dir = tempfile::tempdir().unwrap();
    let live = local(&dir.path().join("live"));
    let names = ["a", "b"].map(|letter| letter.repeat(250));
    let all = [("short", 1), (names[0].as_str(), 2), (names[1].as_str(), 3)];
    for (name, value) in all {
        put(&live, &REPOS, name, value).await;
    }
    put(&live, &REPOS, "gone", 4).await;
    REPOS.delete(&live, &cipher(), "gone").await.unwrap();
    let backup = local(&dir.path().join("backup"));
    back_up(&live, &backup, &REPOS).await.unwrap();

    let mut writes = 0;
    loop {
        let fresh = Dying {
            inner: local(&dir.path().join(format!("fresh-{writes}"))),
            writes_left: AtomicUsize::new(writes),
        };
        let (cipher, repos) = (cipher(), REPOS);
        let restore = || {
            restore_collection(
                Source::new(&backup, &cipher),
                Destination::new(&fresh, &cipher),
                &repos,
                "daily",
                RestoreOptions::default(),
            )
        };
        let finished = restore().await.is_ok();
        if !finished {
            fresh.writes_left.store(usize::MAX, Ordering::SeqCst);
            restore().await.unwrap();
        }
        for (name, value) in all {
            let (restored, _) = REPOS.get::<u32>(&fresh, &cipher, name).await.unwrap();
            assert_eq!(restored, Some(value), "{name} after {writes} writes");
        }
        assert_eq!(REPOS.list_tombstones(&fresh, &cipher).await.unwrap().len(), 1);
        if finished {
            break;
        }
        writes += 1;
    }
    assert!(writes > 8, "a write per entry, its time and each checkpoint at least");
}

/// The backup loses an object once its restore has begun, which can then neither
/// finish nor make room for another backup.
#[tokio::test]
async fn an_abandoned_restore_makes_room_for_another_backup() {
    let dir = tempfile::tempdir().unwrap();
    let live = Dying {
        inner: local(&dir.path().join("live")),
        writes_left: AtomicUsize::new(usize::MAX),
    };
    let backup = local(&dir.path().join("backup"));
    let (cipher, users) = (cipher(), USERS);
    for (id, value) in [("good", 1), ("bad", 2)] {
        for name in ["a", "b"] {
            put(&live, &USERS, name, value).await;
        }
        backup_collection(
            Source::new(&live, &cipher),
            Destination::new(&backup, &cipher),
            &USERS,
            id,
            BackupOptions::default(),
        )
        .await
        .unwrap();
    }
    for name in ["a", "b"] {
        put(&live, &USERS, name, 3).await;
    }
    let restore = |id| {
        restore_collection(
            Source::new(&backup, &cipher),
            Destination::new(&live, &cipher),
            &users,
            id,
            overwriting(),
        )
    };
    let none = abandon_restore(&live, &cipher, &USERS).await.unwrap_err();
    assert!(none.to_string().contains("no unfinished restore"), "{none:#}");

    // Its record and "a".
    live.writes_left.store(2, Ordering::SeqCst);
    assert!(restore("bad").await.is_err());
    live.writes_left.store(usize::MAX, Ordering::SeqCst);
    backup
        .delete(".conf/backups/bad/users/b.json")
        .await
        .unwrap()
        .ensure_complete()
        .unwrap();
    let error = restore("bad").await.err().unwrap();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{:#}", error);
    let refused = restore("good").await.unwrap_err();
    assert!(refused.to_string().contains("abandon_restore"), "{refused:#}");
    assert_eq!(ErrorKind::of(&refused), ErrorKind::Conflict, "{:#}", refused);

    let abandoned = abandon_restore(&live, &cipher, &USERS).await.unwrap();

    assert_eq!(abandoned.backup_id, "bad");
    assert_eq!(entries(&live, &USERS).await, named(&[("a", 2), ("b", 3)]));
    assert!(abandon_restore(&live, &cipher, &USERS).await.is_err());
    assert!(restore("bad").await.is_err(), "refused before it writes anything");
    restore("good").await.unwrap();
    assert_eq!(entries(&live, &USERS).await, named(&[("a", 1), ("b", 1)]));
}

/// The manifest and the restore progress as 0.6.3 stored them.
#[tokio::test]
async fn an_older_versions_unfinished_restore_is_finished() {
    #[derive(serde::Serialize)]
    struct OldManifest {
        backup_id: &'static str,
        collection_prefix: &'static str,
        started_at_ms: u64,
        finished_at_ms: u64,
        consistency: BackupConsistency,
        includes_tombstones: bool,
        entity_count: usize,
        tombstone_count: usize,
        entity_conflicts: usize,
        tombstone_conflicts: usize,
    }
    #[derive(serde::Serialize)]
    struct OldProgress {
        backup_id: &'static str,
        started_at_ms: u64,
        phase: RestorePhase,
        last_name: Option<&'static str>,
        last_key: Option<&'static str>,
        entities_restored: u64,
        tombstones_restored: u64,
    }
    let dir = tempfile::tempdir().unwrap();
    let live = with_history(&dir.path().join("live")).await;
    let (_, tombstone) = USERS.list_tombstones(&live, &cipher()).await.unwrap().remove(0);
    let backup = local(&dir.path().join("backup"));
    let manifest = OldManifest {
        backup_id: "daily",
        collection_prefix: "users",
        started_at_ms: 1,
        finished_at_ms: 2,
        consistency: BackupConsistency::FuzzySnapshot,
        includes_tombstones: true,
        entity_count: 1,
        tombstone_count: 1,
        entity_conflicts: 0,
        tombstone_conflicts: 0,
    };
    let at = ".conf/backups/daily/users";
    assert_eq!(
        put_json(&backup, &format!("{at}/kept.json"), &3u32, None, &cipher())
            .await
            .unwrap(),
        Cas::Ok
    );
    assert_eq!(
        put_json(
            &backup,
            &format!("{at}/.deleted/gone.json"),
            &tombstone,
            None,
            &cipher(),
        )
        .await
        .unwrap(),
        Cas::Ok
    );
    assert_eq!(
        put_json(&backup, &format!("{at}.manifest.json"), &manifest, None, &cipher())
            .await
            .unwrap(),
        Cas::Ok
    );

    // Entities done, tombstones not: into the bucket that has the archives.
    let progress = OldProgress {
        backup_id: "daily",
        started_at_ms: 1,
        phase: RestorePhase::Tombstones,
        last_name: Some("kept"),
        last_key: None,
        entities_restored: 1,
        tombstones_restored: 0,
    };
    USERS.forget_tombstone(&live, &cipher(), "gone").await.unwrap();
    assert_eq!(
        put_json(&live, "users/.restore.json", &progress, None, &cipher())
            .await
            .unwrap(),
        Cas::Ok
    );
    let restored = restore_collection(
        Source::new(&backup, &cipher()),
        Destination::new(&live, &cipher()),
        &USERS,
        "daily",
        RestoreOptions::default(),
    )
    .await;
    let restored = restored.unwrap();
    assert!(!restored.manifest.includes_history);
    assert_eq!(restored.manifest.kind, None);

    USERS.restore::<u32>(&live, &cipher(), "gone").await.unwrap();
    assert_eq!(entries(&live, &USERS).await, named(&[("gone", 5), ("kept", 3)]));
}

/// Live keys of the two never meet: one's entries end in `/meta.json`.
#[tokio::test]
async fn collections_with_nested_prefixes_share_a_backup_id() {
    const REPOS: Collection = Collection::new_with_suffix("repos", "/meta.json");
    const HOOKS: Collection = Collection::new("repos/hooks");
    for order in [[&REPOS, &HOOKS], [&HOOKS, &REPOS]] {
        let dir = tempfile::tempdir().unwrap();
        let (live, backup) = (local(&dir.path().join("live")), local(&dir.path().join("backup")));
        put(&live, &REPOS, "web", 1).await;
        put(&live, &HOOKS, "push", 2).await;
        for collection in order {
            assert_eq!(back_up(&live, &backup, collection).await.unwrap(), 1);
        }

        assert_eq!(restored(&backup, &REPOS).await, named(&[("web", 1)]));
        assert_eq!(restored(&backup, &HOOKS).await, named(&[("push", 2)]));
    }
}

/// Moves a backup of `repos/hooks` to where 0.6.3 and earlier wrote it.
#[tokio::test]
async fn a_nested_backup_from_an_older_version_is_still_found() {
    // Those versions recorded no creation time.
    const HOOKS: Collection = Collection::new("repos/hooks").without_history();
    let dir = tempfile::tempdir().unwrap();
    let (live, backup) = (local(&dir.path().join("live")), local(&dir.path().join("backup")));
    put(&live, &HOOKS, "push", 2).await;
    let manifest = backup_collection(
        Source::new(&live, &cipher()),
        Destination::new(&backup, &cipher()),
        &HOOKS,
        "daily",
        BackupOptions::default(),
    )
    .await
    .unwrap();
    for key in list_all_keys(&backup, ".conf/backups/").await.unwrap() {
        backup.delete(&key).await.unwrap().ensure_complete().unwrap();
    }
    let old = ".conf/backups/daily/repos/hooks";
    assert_eq!(
        put_json(&backup, &format!("{old}/push.json"), &2u32, None, &cipher())
            .await
            .unwrap(),
        Cas::Ok
    );
    assert_eq!(
        put_json(&backup, &format!("{old}.manifest.json"), &manifest, None, &cipher())
            .await
            .unwrap(),
        Cas::Ok
    );

    assert_eq!(restored(&backup, &HOOKS).await, named(&[("push", 2)]));
    assert!(back_up(&live, &backup, &HOOKS).await.is_err(), "the id is taken");
    let kept = get_json::<u32>(&backup, &format!("{old}/push.json"), &cipher()).await;
    assert_eq!(kept.unwrap().0, 2);
}

#[tokio::test]
async fn blobs_come_back_whole() {
    let pages = Blob::new("site/pages").with_part_bytes(4);
    let dir = tempfile::tempdir().unwrap();
    let bucket = |name: &str| -> Arc<dyn Backend> { Arc::new(local(&dir.path().join(name))) };
    let (live, backup, fresh) = (bucket("live"), bucket("backup"), bucket("fresh"));
    let live_cipher = Arc::new(cipher());
    let backup_cipher = Arc::new(Cipher::from_key(&[8; 32], CipherAlgorithm::default()));
    for (name, body) in [("empty", "".as_bytes()), ("en/home", b"several parts")] {
        let cas = pages.put(live.as_ref(), &live_cipher, name, body, None).await;
        assert_eq!(cas.unwrap(), Cas::Ok);
    }

    let run = || {
        backup_blobs(
            BlobSource::new(&live, &live_cipher),
            Destination::new(backup.as_ref(), &backup_cipher),
            &pages,
            "daily",
        )
    };
    assert_eq!(run().await.unwrap().entity_count, 2);
    assert!(run().await.is_err(), "the id is taken");

    // Something newer is in the way of one of them.
    assert_eq!(
        pages
            .put(fresh.as_ref(), &live_cipher, "en/home", b"newer", None)
            .await
            .unwrap(),
        Cas::Ok
    );
    restore_blobs(
        BlobSource::new(&backup, &backup_cipher),
        Destination::new(fresh.as_ref(), &live_cipher),
        &pages,
        "daily",
        overwriting(),
    )
    .await
    .unwrap();
    assert_eq!(pages.list_names(fresh.as_ref()).await.unwrap(), ["empty", "en/home"]);
    for (name, body) in [("empty", "".as_bytes()), ("en/home", b"several parts")] {
        let (restored, _) = pages.get(&fresh, &live_cipher, name).await.unwrap();
        assert_eq!(restored.as_deref(), Some(body), "{name}");
    }

    // As a collection it would restore manifests without parts.
    let as_collection = Collection::new("site/pages");
    let result = restore_collection(
        Source::new(backup.as_ref(), &backup_cipher),
        Destination::new(fresh.as_ref(), &live_cipher),
        &as_collection,
        "daily",
        overwriting(),
    );
    assert!(result.await.is_err());
}

/// Entries of any name count, what else a collection leaves behind doesn't.
#[tokio::test]
async fn a_restore_refuses_a_collection_that_holds_entries() {
    let dir = tempfile::tempdir().unwrap();
    let live = local(dir.path());
    put(&live, &USERS, "a", 1).await;
    back_up(&live, &live, &USERS).await.unwrap();
    USERS.delete(&live, &cipher(), "a").await.unwrap();
    put(&live, &USERS, "b", 2).await;
    let cipher = cipher();
    let users = USERS;
    let restore = |options| {
        let (from, to) = (Source::new(&live, &cipher), Destination::new(&live, &cipher));
        restore_collection(from, to, &users, "daily", options)
    };
    let before = list_all_keys(&live, "").await.unwrap();

    let refused = restore(RestoreOptions::default()).await.unwrap_err();
    assert!(refused.to_string().contains("OnExisting::Overwrite"), "{refused:#}");
    assert_eq!(ErrorKind::of(&refused), ErrorKind::Conflict, "{:#}", refused);
    assert_eq!(list_all_keys(&live, "").await.unwrap(), before);

    USERS.delete(&live, &cipher, "b").await.unwrap();
    let report = restore(RestoreOptions::default()).await.unwrap();
    assert_eq!(report.manifest.kind, Some(BackupKind::Collection));
    assert_eq!(entries(&live, &USERS).await, named(&[("a", 1)]));

    put(&live, &USERS, "a", 3).await;
    put(&live, &USERS, "b", 3).await;
    restore(overwriting()).await.unwrap();
    assert_eq!(entries(&live, &USERS).await, named(&[("a", 1), ("b", 3)]));
}

const PAGES: Blob = Blob::new("pages").with_part_bytes(4);

/// Blobs `a` and `b`, backed up as "daily" into the second bucket.
async fn blobs_backed_up(dir: &Path) -> (Arc<dyn Backend>, Arc<Cipher>) {
    let live = local(&dir.join("live"));
    let live: Arc<dyn Backend> = Arc::new(live);
    let backup: Arc<dyn Backend> = Arc::new(local(&dir.join("backup")));
    let cipher = Arc::new(cipher());
    for name in ["a", "b"] {
        assert_eq!(
            PAGES
                .put(live.as_ref(), &cipher, name, b"several parts", None)
                .await
                .unwrap(),
            Cas::Ok
        );
    }
    let destination = Destination::new(backup.as_ref(), &cipher);
    let manifest = backup_blobs(BlobSource::new(&live, &cipher), destination, &PAGES, "daily").await;
    assert_eq!(manifest.unwrap().kind, Some(BackupKind::Blobs));
    (backup, cipher)
}

/// Same length and same first part, another name, shorter, longer.
#[tokio::test]
async fn a_restore_refuses_blobs_other_than_those_of_the_backup() {
    let dir = tempfile::tempdir().unwrap();
    let (backup, cipher) = blobs_backed_up(dir.path()).await;
    for (case, name, body) in [
        ("same-length", "b", b"several pants".as_slice()),
        ("unknown", "c", b"several parts"),
        ("shorter", "b", b"several"),
        ("longer", "b", b"several parts more"),
        ("empty", "b", b""),
    ] {
        let live: Arc<dyn Backend> = Arc::new(local(&dir.path().join(case)));
        assert_eq!(
            PAGES.put(live.as_ref(), &cipher, name, body, None).await.unwrap(),
            Cas::Ok
        );
        let before = list_all_keys(live.as_ref(), "").await.unwrap();
        let restore = async |options| {
            let destination = Destination::new(live.as_ref(), &cipher);
            restore_blobs(BlobSource::new(&backup, &cipher), destination, &PAGES, "daily", options).await
        };

        let refused = restore(RestoreOptions::default()).await.unwrap_err();
        assert!(refused.to_string().contains("OnExisting::Overwrite"), "{refused:#}");
        assert_eq!(ErrorKind::of(&refused), ErrorKind::Conflict, "{:#}", refused);
        assert_eq!(list_all_keys(live.as_ref(), "").await.unwrap(), before, "{case}");
        let (kept, _) = PAGES.get(&live, &cipher, name).await.unwrap();
        assert_eq!(kept.as_deref(), Some(body), "{case}");

        restore(overwriting()).await.unwrap();
        let (replaced, _) = PAGES.get(&live, &cipher, "b").await.unwrap();
        assert_eq!(replaced.as_deref(), Some(b"several parts".as_slice()), "{case}");
    }
}

/// Cut off after every possible number of writes, then run again with the same
/// options.
#[tokio::test]
async fn an_interrupted_blob_restore_can_be_run_again() {
    let dir = tempfile::tempdir().unwrap();
    let (backup, cipher) = blobs_backed_up(dir.path()).await;
    let mut writes = 0;
    loop {
        let fresh = Arc::new(Dying {
            inner: local(&dir.path().join(format!("fresh-{writes}"))),
            writes_left: AtomicUsize::new(writes),
        });
        let live: Arc<dyn Backend> = fresh.clone();
        let restore = async || {
            let destination = Destination::new(live.as_ref(), &cipher);
            let options = RestoreOptions::default();
            restore_blobs(BlobSource::new(&backup, &cipher), destination, &PAGES, "daily", options).await
        };
        let finished = restore().await.is_ok();
        fresh.writes_left.store(usize::MAX, Ordering::SeqCst);
        restore().await.unwrap();
        for name in ["a", "b"] {
            let (body, _) = PAGES.get(&live, &cipher, name).await.unwrap();
            let expected = b"several parts".as_slice();
            assert_eq!(body.as_deref(), Some(expected), "{name} after {writes} writes");
        }
        if finished {
            break;
        }
        writes += 1;
    }
    assert_eq!(writes, 14, "four parts, a manifest and two of the mark each");
}
