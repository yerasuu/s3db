//! What a backup id keeps apart: runs of the same collection, and collections
//! whose prefixes nest.

use anyhow::{Result, bail};
use s3db::backup::{backup_blobs, backup_collection, restore_blobs, restore_collection};
use s3db::{
    Backend, Blob, Cas, Cipher, CipherAlgorithm, Collection, DeleteOutcome, LocalBackend, LocalEngine, LocalParams,
    get_json, list_all_keys, put_json,
};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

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
    LocalBackend::new(&LocalParams {
        bucket: root.to_string_lossy().into_owned(),
        engine: LocalEngine::Redb,
    })
}

fn cipher() -> Cipher {
    Cipher::from_key(&[7; 32], CipherAlgorithm::default())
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
    let manifest = backup_collection(from, &cipher(), to, &cipher(), collection, "daily", true).await?;
    Ok(manifest.entity_count)
}

/// What restoring `collection` into an empty bucket gives.
async fn restored(backup: &dyn Backend, collection: &Collection) -> Vec<(String, u32)> {
    let dir = tempfile::tempdir().unwrap();
    let fresh = local(dir.path());
    restore_collection(backup, &cipher(), &fresh, &cipher(), collection, "daily")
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

    backup.writes_left.store(usize::MAX, Ordering::SeqCst);
    live.delete(&USERS.key("a").unwrap()).await.unwrap();
    let error = back_up(&live, &backup, &USERS).await.unwrap_err();
    assert!(error.to_string().contains("users/a.json"), "{error}");
}

/// Losing an object of the backup, or damaging one, is found out before the
/// destination is touched, and another backup can still be restored.
#[tokio::test]
async fn an_unusable_backup_changes_nothing_and_blocks_nothing() {
    let dir = tempfile::tempdir().unwrap();
    for (case, object) in [("entity", "b.json"), ("tombstone", ".deleted/gone.json")] {
        for damaged in [false, true] {
            let live = local(&dir.path().join(format!("{case}-{damaged}")));
            for name in ["a", "b", "gone"] {
                put(&live, &USERS, name, 1).await;
            }
            USERS.delete(&live, &cipher(), "gone").await.unwrap();
            for id in ["bad", "good"] {
                backup_collection(&live, &cipher(), &live, &cipher(), &USERS, id, true)
                    .await
                    .unwrap();
            }
            let object = format!(".conf/backups/bad/users/{object}");
            let (mut body, etag) = live.get(&object).await.unwrap();
            if damaged {
                *body.last_mut().unwrap() ^= 1;
                live.put_cas(&object, body, etag.as_deref()).await.unwrap();
            } else {
                live.delete(&object).await.unwrap();
            }
            put(&live, &USERS, "a", 2).await;

            let bad = restore_collection(&live, &cipher(), &live, &cipher(), &USERS, "bad").await;
            assert!(bad.is_err(), "{case}, damaged: {damaged}");
            assert_eq!(entries(&live, &USERS).await, named(&[("a", 2), ("b", 1)]), "{case}");

            restore_collection(&live, &cipher(), &live, &cipher(), &USERS, "good")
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

    restore_collection(&live, &cipher(), &live, &cipher(), &USERS, "daily")
        .await
        .unwrap();

    assert_eq!(entries(&live, &USERS).await, named(&[("again", 2)]));
    let tombstones = USERS.list_tombstones(&live, &cipher()).await.unwrap();
    let names: Vec<_> = tombstones.into_iter().map(|(name, _)| name).collect();
    assert_eq!(names, ["gone"]);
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
    const HOOKS: Collection = Collection::new("repos/hooks");
    let dir = tempfile::tempdir().unwrap();
    let (live, backup) = (local(&dir.path().join("live")), local(&dir.path().join("backup")));
    put(&live, &HOOKS, "push", 2).await;
    let manifest = backup_collection(&live, &cipher(), &backup, &cipher(), &HOOKS, "daily", true)
        .await
        .unwrap();
    for key in list_all_keys(&backup, ".conf/backups/").await.unwrap() {
        backup.delete(&key).await.unwrap();
    }
    let old = ".conf/backups/daily/repos/hooks";
    put_json(&backup, &format!("{old}/push.json"), &2u32, None, &cipher())
        .await
        .unwrap();
    put_json(&backup, &format!("{old}.manifest.json"), &manifest, None, &cipher())
        .await
        .unwrap();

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

    let run = || backup_blobs(&live, &live_cipher, backup.as_ref(), &backup_cipher, &pages, "daily");
    assert_eq!(run().await.unwrap().entity_count, 2);
    assert!(run().await.is_err(), "the id is taken");

    // Something newer is in the way of one of them.
    pages
        .put(fresh.as_ref(), &live_cipher, "en/home", b"newer", None)
        .await
        .unwrap();
    restore_blobs(&backup, &backup_cipher, fresh.as_ref(), &live_cipher, &pages, "daily")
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
        backup.as_ref(),
        &backup_cipher,
        fresh.as_ref(),
        &live_cipher,
        &as_collection,
        "daily",
    );
    assert!(result.await.is_err());
}
