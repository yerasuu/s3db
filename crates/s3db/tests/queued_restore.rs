//! Backups and restores with entries and blobs that are only queued.

use s3db::backup::{
    BackupOptions, BlobSource, Destination, OnExisting, RestoreOptions, Source, backup_blobs, backup_collection,
    restore_blobs, restore_collection,
};
use s3db::error::ErrorKind;
use s3db::{Backend, Blob, Cas, Cipher, Collection, CompressionStrategy, LocalBackend, SpooledBackend};
use std::sync::Arc;

mod queue_owner;

use queue_owner::{QUEUES, spooled, store};

static DOCS: Collection = Collection::new("docs");
static FILES: Blob = Blob::new("files");

const ID: &str = "one";

/// A backup of the entry and the blob `a`.
async fn backup(store: &Arc<LocalBackend>) {
    let cipher = Arc::new(Cipher::disabled());
    let backend: Arc<dyn Backend> = store.clone();
    assert_eq!(DOCS.put(&*backend, &cipher, "a", &1, None).await.unwrap(), Cas::Ok);
    let put = FILES.put(&*backend, &cipher, "a", b"backed up", None).await.unwrap();
    assert_eq!(put, Cas::Ok);
    let source = Source::new(&*backend, &cipher);
    let destination = || Destination::new(&*backend, &cipher);
    backup_collection(source, destination(), &DOCS, ID, BackupOptions::default())
        .await
        .unwrap();
    backup_blobs(BlobSource::new(&backend, &cipher), destination(), &FILES, ID)
        .await
        .unwrap();
}

async fn restore_docs(from: &Arc<LocalBackend>, to: &SpooledBackend, on_existing: OnExisting) -> anyhow::Result<()> {
    let cipher = Cipher::disabled();
    let source = Source::new(from.as_ref(), &cipher);
    let options = RestoreOptions::default().on_existing(on_existing);
    restore_collection(source, Destination::new(to, &cipher), &DOCS, ID, options)
        .await
        .map(drop)
}

async fn restore_files(from: &Arc<LocalBackend>, to: &SpooledBackend, on_existing: OnExisting) -> anyhow::Result<()> {
    let cipher = Arc::new(Cipher::disabled());
    let from: Arc<dyn Backend> = from.clone();
    let options = RestoreOptions::default().on_existing(on_existing);
    let source = BlobSource::new(&from, &cipher);
    restore_blobs(source, Destination::new(to, &cipher), &FILES, ID, options)
        .await
        .map(drop)
}

fn sealed(key: &str, plain: &[u8]) -> Vec<u8> {
    Cipher::disabled().seal(key, plain, CompressionStrategy::None).unwrap()
}

async fn keys(store: &LocalBackend, prefix: &str) -> Vec<String> {
    let listed = store.list_prefix(prefix).await.unwrap();
    listed.into_iter().map(|(key, _)| key).collect()
}

fn refused(result: anyhow::Result<()>) {
    let error = result.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Conflict, "{error:#}");
    assert!(format!("{error:#}").contains("recover_pending"), "{error:#}");
}

/// One that the backup has, and one that it doesn't.
#[tokio::test]
async fn a_restore_into_an_empty_collection_sees_what_is_queued_there() {
    let from_dir = tempfile::tempdir().unwrap();
    let from = store(from_dir.path());
    backup(&from).await;
    for queue in QUEUES {
        for key in ["docs/a.json", "docs/b.json"] {
            let dir = tempfile::tempdir().unwrap();
            let to = store(dir.path());
            let [backend, other] = queue.with(&to, dir.path(), (key, sealed(key, &[2]), None)).await;
            refused(restore_docs(&from, &backend, OnExisting::Refuse).await);
            assert!(keys(&to, "docs/").await.is_empty(), "{queue:?} {key}");

            assert_eq!(other.recover_pending().await.unwrap().resolved, 1, "{queue:?} {key}");
            let error = restore_docs(&from, &backend, OnExisting::Refuse).await.unwrap_err();
            assert!(format!("{error:#}").contains("Overwrite"), "{error:#}");
        }
    }
}

#[tokio::test]
async fn a_restore_of_blobs_sees_the_manifests_that_are_queued() {
    let from_dir = tempfile::tempdir().unwrap();
    let from = store(from_dir.path());
    backup(&from).await;
    for queue in QUEUES {
        let key = "files/b.json";
        let dir = tempfile::tempdir().unwrap();
        let to = store(dir.path());
        let [backend, _other] = queue.with(&to, dir.path(), (key, sealed(key, b"{}"), None)).await;
        refused(restore_files(&from, &backend, OnExisting::Refuse).await);
        assert!(keys(&to, "files/").await.is_empty(), "{queue:?}");

        let _ = FILES.delete(backend.as_ref(), &Cipher::disabled(), "b").await.unwrap();
        restore_files(&from, &backend, OnExisting::Refuse).await.unwrap();
    }
}

/// What is restored stays over what was queued before it, which isn't lost, and the rest is delivered.
#[tokio::test]
async fn a_restore_that_overwrites_goes_before_what_is_queued() {
    let cipher = Cipher::disabled();
    let from_dir = tempfile::tempdir().unwrap();
    let from = store(from_dir.path());
    backup(&from).await;
    let dir = tempfile::tempdir().unwrap();
    let to = store(dir.path());
    let backend = spooled(&to, dir.path());
    for key in ["docs/a.json", "docs/b.json"] {
        backend.enqueue(key, sealed(key, &[2]), None).await.unwrap();
    }
    restore_docs(&from, &backend, OnExisting::Overwrite).await.unwrap();
    let report = backend.recover_pending().await.unwrap();
    assert_eq!((report.resolved, report.set_aside), (1, 1));
    let (a, _) = DOCS.get::<i32>(to.as_ref(), &cipher, "a").await.unwrap();
    let (b, _) = DOCS.get::<i32>(to.as_ref(), &cipher, "b").await.unwrap();
    assert_eq!((a, b), (Some(1), Some(2)));
}

/// Neither an update nor what isn't an entry of the collection is about to put one in it.
#[tokio::test]
async fn a_restore_goes_on_with_other_things_queued() {
    let from_dir = tempfile::tempdir().unwrap();
    let from = store(from_dir.path());
    backup(&from).await;
    let dir = tempfile::tempdir().unwrap();
    let to = store(dir.path());
    let backend = spooled(&to, dir.path());
    backend.enqueue("docs2/a.json", b"2".to_vec(), None).await.unwrap();
    backend
        .enqueue("docs/a.json", b"2".to_vec(), Some("gone"))
        .await
        .unwrap();
    backend.enqueue("files/.parts/x/0", b"2".to_vec(), None).await.unwrap();
    restore_docs(&from, &backend, OnExisting::Refuse).await.unwrap();
    restore_files(&from, &backend, OnExisting::Refuse).await.unwrap();
}
