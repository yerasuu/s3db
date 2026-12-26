//! Deleting the backups under one id, and nothing else.

use anyhow::Result;
use s3db::ErrorKind;
use s3db::backup::{
    BackupOptions, BlobSource, Destination, RestoreOptions, Source, backup_blobs, backup_collection, delete_backup,
    restore_blobs, restore_collection,
};
use s3db::ttl::set_expiry;
use s3db::{
    Backend, Blob, Cas, Cipher, CipherAlgorithm, Collection, DeleteOutcome, LocalBackend, LocalEngine, LocalParams,
    list_all_keys,
};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, SystemTime};

const USERS: Collection = Collection::new("users");
/// Its backup is stored under a layout of its own.
const HOOKS: Collection = Collection::new("repos/hooks");
const PAGES: Blob = Blob::new("pages").with_part_bytes(4);

fn local(root: &Path) -> LocalBackend {
    LocalBackend::new(&LocalParams::new(
        root.to_string_lossy().into_owned(),
        LocalEngine::Redb,
    ))
}

fn cipher() -> Arc<Cipher> {
    Arc::new(Cipher::from_key(&[7; 32], CipherAlgorithm::default()))
}

/// A backend that stops deleting once `deletes_left` runs out, and says so.
#[derive(Debug)]
struct Stubborn {
    inner: LocalBackend,
    deletes_left: AtomicUsize,
}

#[async_trait::async_trait]
impl Backend for Stubborn {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.inner.get(key).await
    }
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        self.inner.put_cas(key, body, expected_etag).await
    }
    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        self.delete_many(&[key.to_string()]).await
    }
    async fn delete_cas(&self, key: &str, expected_etag: &str) -> Result<Cas> {
        self.inner.delete_cas(key, expected_etag).await
    }
    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        let left = self.deletes_left.load(Ordering::SeqCst);
        let deleted = left.min(keys.len());
        self.deletes_left.store(left - deleted, Ordering::SeqCst);
        self.inner.delete_many(&keys[..deleted]).await?.ensure_complete()?;
        Ok(DeleteOutcome::new(keys.len(), deleted))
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

/// `USERS`, `HOOKS` and `PAGES`, every one of them backed up in `to` under each of
/// `ids`. One entry has the name of a manifest.
async fn back_up_all(from: &Arc<dyn Backend>, to: &dyn Backend, ids: &[&str]) {
    let cipher = cipher();
    for (collection, name) in [
        (&USERS, "a"),
        (&USERS, "b.manifest"),
        (&USERS, "gone"),
        (&HOOKS, "push"),
    ] {
        let cas = collection.put(from.as_ref(), &cipher, name, &1u32, None).await;
        assert_eq!(cas.unwrap(), Cas::Ok);
        set_expiry(
            from.as_ref(),
            &cipher,
            collection,
            name,
            SystemTime::now() + Duration::from_secs(3_600),
        )
        .await
        .unwrap();
    }
    USERS.delete(from.as_ref(), &cipher, "gone").await.unwrap();
    for name in ["home", "x.manifest"] {
        let cas = PAGES.put(from.as_ref(), &cipher, name, b"several parts", None).await;
        assert_eq!(cas.unwrap(), Cas::Ok);
    }
    for id in ids {
        for collection in [&USERS, &HOOKS] {
            backup_collection(
                Source::new(from.as_ref(), &cipher),
                Destination::new(to, &cipher),
                collection,
                id,
                BackupOptions::default(),
            )
            .await
            .unwrap();
        }
        backup_blobs(
            BlobSource::new(from, &cipher),
            Destination::new(to, &cipher),
            &PAGES,
            id,
        )
        .await
        .unwrap();
    }
}

/// Restores all three into a new bucket. `true` for each that says it is complete,
/// after checking that it is; one that doesn't must have written nothing.
async fn restorable(backup: &Arc<dyn Backend>, root: &Path, id: &str) -> [bool; 3] {
    let (fresh, cipher) = (local(root), cipher());
    let mut restored = [false; 3];
    for (index, collection, names) in [(0, &USERS, &["a", "b.manifest"][..]), (1, &HOOKS, &["push"])] {
        let result = restore_collection(
            Source::new(backup.as_ref(), &cipher),
            Destination::new(&fresh, &cipher),
            collection,
            id,
            RestoreOptions::default(),
        )
        .await;
        restored[index] = result.is_ok();
        let expected = if restored[index] { names } else { &[] };
        assert_eq!(collection.list_names(&fresh).await.unwrap(), expected);
    }
    let result = restore_blobs(
        BlobSource::new(backup, &cipher),
        Destination::new(&fresh, &cipher),
        &PAGES,
        id,
        RestoreOptions::default(),
    )
    .await;
    restored[2] = result.is_ok();
    let expected: &[&str] = if restored[2] { &["home", "x.manifest"] } else { &[] };
    assert_eq!(PAGES.list_names(&fresh).await.unwrap(), expected);
    restored
}

#[tokio::test]
async fn only_the_backups_of_that_id_go() {
    let dir = tempfile::tempdir().unwrap();
    let bucket: Arc<dyn Backend> = Arc::new(local(&dir.path().join("bucket")));
    back_up_all(&bucket, bucket.as_ref(), &["day-1", "day-10"]).await;
    let of_the_other = |keys: Vec<String>| -> Vec<String> {
        let gone = ".conf/backups/day-1/";
        keys.into_iter().filter(|key| !key.starts_with(gone)).collect()
    };
    let expected = of_the_other(list_all_keys(bucket.as_ref(), "").await.unwrap());

    delete_backup(bucket.as_ref(), "day-1").await.unwrap();

    assert_eq!(list_all_keys(bucket.as_ref(), "").await.unwrap(), expected);
    assert_eq!(restorable(&bucket, &dir.path().join("1"), "day-1").await, [false; 3]);
    assert_eq!(restorable(&bucket, &dir.path().join("10"), "day-10").await, [true; 3]);
    // The id is free again.
    backup_collection(
        Source::new(bucket.as_ref(), &cipher()),
        Destination::new(bucket.as_ref(), &cipher()),
        &USERS,
        "day-1",
        BackupOptions::default(),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn a_name_that_is_not_a_stored_backup_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let bucket: Arc<dyn Backend> = Arc::new(local(dir.path()));
    back_up_all(&bucket, bucket.as_ref(), &["daily"]).await;
    let before = list_all_keys(bucket.as_ref(), "").await.unwrap();

    for id in [
        "",
        ".",
        "..",
        "/",
        "daily/",
        "daily/users",
        "../backups",
        ".nested",
        "daily\n",
        "dail",
        "weekly",
    ] {
        let error = delete_backup(bucket.as_ref(), id).await.unwrap_err();
        assert!(error.to_string().contains("backup id"), "{id:?}: {error:#}");
        let kind = if ["dail", "weekly"].contains(&id) {
            ErrorKind::NotFound
        } else {
            ErrorKind::InvalidInput
        };
        assert_eq!(ErrorKind::of(&error), kind, "{id:?}: {error:#}");
    }

    assert_eq!(list_all_keys(bucket.as_ref(), "").await.unwrap(), before);
}

/// Cut off after every possible number of deletes.
#[tokio::test]
async fn a_partly_deleted_backup_never_restores_as_a_whole_one() {
    let dir = tempfile::tempdir().unwrap();
    let live: Arc<dyn Backend> = Arc::new(local(&dir.path().join("live")));
    let mut deletes = 0;
    let mut seen = Vec::new();
    loop {
        let at = dir.path().join(deletes.to_string());
        let backup = Arc::new(Stubborn {
            inner: local(&at.join("backup")),
            deletes_left: AtomicUsize::new(deletes),
        });
        if deletes == 0 {
            back_up_all(&live, backup.as_ref(), &["daily"]).await;
        } else {
            let cipher = cipher();
            for collection in [&USERS, &HOOKS] {
                backup_collection(
                    Source::new(live.as_ref(), &cipher),
                    Destination::new(backup.as_ref(), &cipher),
                    collection,
                    "daily",
                    BackupOptions::default(),
                )
                .await
                .unwrap();
            }
            backup_blobs(
                BlobSource::new(&live, &cipher),
                Destination::new(backup.as_ref(), &cipher),
                &PAGES,
                "daily",
            )
            .await
            .unwrap();
        }
        let outcome = delete_backup(backup.as_ref(), "daily").await;
        if let Err(error) = &outcome {
            assert_eq!(ErrorKind::of(error), ErrorKind::Unconfirmed, "{:#}", error);
        }
        let finished = outcome.is_ok();
        let as_backend: Arc<dyn Backend> = backup.clone();
        seen.push(restorable(&as_backend, &at.join("fresh"), "daily").await);
        if finished {
            break;
        }
        backup.deletes_left.store(usize::MAX, Ordering::SeqCst);
        delete_backup(backup.as_ref(), "daily").await.unwrap();
        let left = list_all_keys(backup.as_ref(), ".conf/backups/").await.unwrap();
        assert_eq!(left, Vec::<String>::new(), "after {deletes} deletes");
        deletes += 1;
    }
    assert_eq!(seen.first(), Some(&[true; 3]), "nothing was deleted");
    assert_eq!(seen.last(), Some(&[false; 3]));
    assert!(deletes > 15, "a delete per object at least, not {deletes}");
}
