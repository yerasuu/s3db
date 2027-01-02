//! What isn't there, and what a restore finds broken, told apart by `ErrorKind`.

use s3db::backup::{
    BackupOptions, BlobSource, Destination, RestoreOptions, Source, abandon_restore, backup_collection, restore_blobs,
    restore_collection,
};
use s3db::ttl::set_expiry;
use s3db::{
    Backend, Blob, Cas, Cipher, CipherAlgorithm, Collection, ErrorKind, LocalBackend, LocalEngine, LocalParams,
    MultiIndex, SecondaryIndex, Segment, ShardedIndex,
};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

/// `crate::not_over_ballots!(why, test)`: a test that `s3_semantics`, which mounts this file over ballots, ignores. By
/// the path it is the one of that binary there, and this one where this file is the binary.
#[allow(unused_macros)]
macro_rules! not_over_ballots {
    ($why:literal, $test:item) => {
        $test
    };
}
#[allow(unused_imports)]
pub(crate) use not_over_ballots;

const NOTES: Collection = Collection::new("notes");
const FILES: Blob = Blob::new("files");

fn backend(root: &Path) -> LocalBackend {
    LocalBackend::new(&LocalParams::new(
        root.to_string_lossy().into_owned(),
        LocalEngine::Redb,
    ))
}

fn cipher() -> Cipher {
    Cipher::from_key(&[7u8; 32], CipherAlgorithm::default())
}

#[track_caller]
fn assert_kind(error: &anyhow::Error, kind: ErrorKind) {
    assert_eq!(ErrorKind::of(error), kind, "{error:#}");
}

async fn damage(backend: &LocalBackend, key: &str) {
    let etag = backend.get(key).await.unwrap().1;
    let written = backend.put_cas(key, b"damaged".to_vec(), etag.as_deref()).await;
    assert_eq!(written.unwrap(), Cas::Ok);
}

#[tokio::test]
async fn restoring_what_is_not_there_is_not_found() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = (backend(dir.path()), cipher());
    let error = NOTES.restore::<u32>(&backend, &cipher, "a").await.unwrap_err();
    assert_kind(&error, ErrorKind::NotFound);

    let shared: Arc<dyn Backend> = Arc::new(self::backend(&dir.path().join("other")));
    let shared_cipher = Arc::new(self::cipher());
    let error = restore_collection(
        Source::new(&backend, &cipher),
        Destination::new(&backend, &cipher),
        &NOTES,
        "none",
        RestoreOptions::default(),
    )
    .await
    .unwrap_err();
    assert_kind(&error, ErrorKind::NotFound);
    let error = restore_blobs(
        BlobSource::new(&shared, &shared_cipher),
        Destination::new(&backend, &cipher),
        &FILES,
        "none",
        RestoreOptions::default(),
    )
    .await
    .unwrap_err();
    assert_kind(&error, ErrorKind::NotFound);
    let error = abandon_restore(&backend, &cipher, &NOTES).await.unwrap_err();
    assert_kind(&error, ErrorKind::NotFound);
}

#[tokio::test]
async fn a_damaged_backup_entry_is_corrupt() {
    let dir = tempfile::tempdir().unwrap();
    let (live, cipher) = (backend(&dir.path().join("live")), cipher());
    let store = backend(&dir.path().join("backup"));
    assert_eq!(NOTES.put(&live, &cipher, "a", &1u32, None).await.unwrap(), Cas::Ok);
    backup_collection(
        Source::new(&live, &cipher),
        Destination::new(&store, &cipher),
        &NOTES,
        "daily",
        BackupOptions::default(),
    )
    .await
    .unwrap();
    let listed = store.list_prefix("").await.unwrap();
    let (entry, _) = listed.iter().find(|(key, _)| key.ends_with("notes/a.json")).unwrap();
    damage(&store, entry).await;
    let fresh = backend(&dir.path().join("fresh"));
    let error = restore_collection(
        Source::new(&store, &cipher),
        Destination::new(&fresh, &cipher),
        &NOTES,
        "daily",
        RestoreOptions::default(),
    )
    .await
    .unwrap_err();
    assert_kind(&error, ErrorKind::Corrupt);
}

#[tokio::test]
async fn an_entry_that_cannot_be_archived_or_restored_is_corrupt() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = (backend(dir.path()), cipher());
    assert_eq!(NOTES.put(&backend, &cipher, "a", &1u32, None).await.unwrap(), Cas::Ok);
    damage(&backend, "notes/a.json").await;
    let etag = backend.get("notes/a.json").await.unwrap().1;
    let error = NOTES
        .put(&backend, &cipher, "a", &2u32, etag.as_deref())
        .await
        .unwrap_err();
    assert_kind(&error, ErrorKind::Corrupt);
    let error = NOTES.delete(&backend, &cipher, "a").await.unwrap_err();
    assert_kind(&error, ErrorKind::Corrupt);

    assert_eq!(NOTES.put(&backend, &cipher, "b", &1u32, None).await.unwrap(), Cas::Ok);
    NOTES.delete(&backend, &cipher, "b").await.unwrap();
    let versions = NOTES.list_versions(&backend, "b").await.unwrap();
    damage(&backend, &format!("notes/.history/b/{}.json", versions[0])).await;
    let error = NOTES.restore::<u32>(&backend, &cipher, "b").await.unwrap_err();
    assert_kind(&error, ErrorKind::Corrupt);
}

#[tokio::test]
async fn a_deadline_before_1970_is_invalid_input() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = (backend(dir.path()), cipher());
    let before = UNIX_EPOCH - Duration::from_secs(1);
    let error = set_expiry(&backend, &cipher, &NOTES, "a", before).await.unwrap_err();
    assert_kind(&error, ErrorKind::InvalidInput);
    assert!(
        error.downcast_ref::<std::time::SystemTimeError>().is_some(),
        "{error:?}"
    );
}

crate::not_over_ballots! {
    "S3 has no native range",
#[tokio::test]
async fn a_damaged_index_entry_is_corrupt() {
    const BY_TAG: MultiIndex = MultiIndex::new("notes", "tag", Segment::Raw);
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = (backend(dir.path()), cipher());

    BY_TAG.add_member(&backend, &cipher, "red", "a").await.unwrap();
    let listed = backend.list_prefix("notes/").await.unwrap();
    damage(&backend, &listed[0].0).await;
    let error = BY_TAG.contains(&backend, &cipher, "red", "a").await.unwrap_err();
    assert_kind(&error, ErrorKind::Corrupt);

    let by_word = SecondaryIndex::new("words", "word", Segment::Raw);
    let written = by_word.put_raw(&backend, &cipher, "a", &1u32, None).await;
    assert_eq!(written.unwrap(), Cas::Ok);
    let listed = backend.list_prefix("words/").await.unwrap();
    damage(&backend, &listed[0].0).await;
    let error = by_word
        .resolve_range::<u32>(&backend, &cipher, "a", "b")
        .await
        .unwrap_err();
    assert_kind(&error, ErrorKind::Corrupt);

    let sharded = ShardedIndex::new("users", "name", Segment::Raw);
    sharded.claim_once(&backend, &cipher, "a", &1u32).await.unwrap();
    let listed = backend.list_prefix("users/").await.unwrap();
    let (entry, _) = listed.iter().find(|(key, _)| key.ends_with("/a.json")).unwrap();
    damage(&backend, entry).await;
    let error = sharded.resolve::<u32>(&backend, &cipher, "a").await.unwrap_err();
    assert_kind(&error, ErrorKind::Corrupt);
}
}

#[tokio::test]
async fn a_blob_with_a_damaged_object_is_corrupt() {
    let dir = tempfile::tempdir().unwrap();
    let shared: Arc<dyn Backend> = Arc::new(backend(dir.path()));
    let cipher = Arc::new(cipher());
    let written = FILES.put(shared.as_ref(), &cipher, "a", b"body", None).await;
    assert_eq!(written.unwrap(), Cas::Ok);
    // The manifest and the part, one at a time.
    let listed = shared.list_prefix("files/").await.unwrap();
    assert_eq!(listed.len(), 2, "{listed:?}");
    for (key, _) in listed {
        let (body, etag) = shared.get(&key).await.unwrap();
        let written = shared.put_cas(&key, b"damaged".to_vec(), etag.as_deref()).await;
        assert_eq!(written.unwrap(), Cas::Ok);
        let error = FILES.get(&shared, &cipher, "a").await.unwrap_err();
        assert_kind(&error, ErrorKind::Corrupt);
        let etag = shared.get(&key).await.unwrap().1;
        let written = shared.put_cas(&key, body, etag.as_deref()).await;
        assert_eq!(written.unwrap(), Cas::Ok);
    }
}
