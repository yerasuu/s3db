//! A name over the limit can't be given to anything new, and whatever an
//! earlier version stored under one stays as usable as before.

use s3db::ErrorKind;
use s3db::atomic::{BatchOutcome, PointerPut, RowPut, put_with_index};
use s3db::backup::{
    BackupOptions, BlobSource, Destination, RestoreOptions, Source, backup_blobs, backup_collection, restore_blobs,
    restore_collection,
};
use s3db::{
    Backend, Blob, Cas, Cipher, CipherAlgorithm, Collection, LocalBackend, LocalEngine, LocalParams, SecondaryIndex,
    Segment, Update, list_all_keys, put_json,
};
use std::path::Path;
use std::sync::Arc;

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
const DOCS: Blob = Blob::new("docs");
const LIMIT: usize = 512;

fn open(root: &Path) -> (Arc<dyn Backend>, Arc<Cipher>) {
    let backend = LocalBackend::new(&LocalParams::new(
        root.to_string_lossy().into_owned(),
        LocalEngine::Redb,
    ));
    let cipher = Cipher::from_key(&[7u8; 32], CipherAlgorithm::default());
    (Arc::new(backend), Arc::new(cipher))
}

fn long_name() -> String {
    "n".repeat(LIMIT + 1)
}

fn assert_too_long(error: anyhow::Error) {
    assert_eq!(ErrorKind::of(&error), ErrorKind::InvalidInput, "{error:#}");
    let error = error.to_string();
    assert!(
        error.contains("513 bytes") && error.contains("512-byte limit"),
        "{error}"
    );
}

crate::not_over_ballots! {
    "S3 has no native transaction",
#[tokio::test]
async fn nothing_is_created_under_a_name_over_the_limit() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = open(dir.path());
    let (backend, cipher) = (backend.as_ref(), cipher.as_ref());
    // Counted in bytes, and over the whole name rather than each component.
    let accented = format!("{}n", "ñ".repeat(LIMIT / 2));
    let nested = format!("{}/{}", "a".repeat(LIMIT / 2), "b".repeat(LIMIT / 2));
    for name in [&long_name(), &accented, &nested] {
        assert_eq!(name.len(), LIMIT + 1);
        assert_too_long(NOTES.put(backend, cipher, name, &1u32, None).await.unwrap_err());
        let created = NOTES
            .update(backend, cipher, name, |value: &mut u32| {
                *value = 1;
                Ok(Update::Write)
            })
            .await;
        assert_too_long(created.unwrap_err());
        assert_too_long(DOCS.put(backend, cipher, name, b"body", None).await.unwrap_err());
        let index = SecondaryIndex::new("by", "value", Segment::Raw);
        let created = put_with_index(
            backend,
            cipher,
            RowPut::new(&NOTES, name, &1u32, None),
            PointerPut::new(&index, "one", &1u32, None),
        )
        .await;
        assert_too_long(created.unwrap_err());
    }
    assert!(list_all_keys(backend, "").await.unwrap().is_empty());

    let longest = "n".repeat(LIMIT);
    assert_eq!(
        NOTES.put(backend, cipher, &longest, &1u32, None).await.unwrap(),
        Cas::Ok
    );
    assert_eq!(DOCS.put(backend, cipher, &longest, b"x", None).await.unwrap(), Cas::Ok);
}
}

crate::not_over_ballots! {
    "S3 has no native transaction",
#[tokio::test]
async fn an_entry_stored_under_a_longer_name_stays_usable() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = open(dir.path());
    let (backend, cipher) = (backend.as_ref(), cipher.as_ref());
    let name = &long_name();
    assert_eq!(
        put_json(backend, &NOTES.key(name).unwrap(), &1u32, None, cipher)
            .await
            .unwrap(),
        Cas::Ok
    );

    assert_eq!(NOTES.list_names(backend).await.unwrap(), [name.as_str()]);
    let (value, etag) = NOTES.get::<u32>(backend, cipher, name).await.unwrap();
    assert_eq!(value, Some(1));
    // Still a conflict: the name is taken, not refused.
    assert_eq!(
        NOTES.put(backend, cipher, name, &2u32, None).await.unwrap(),
        Cas::Conflict
    );
    let overwritten = NOTES.put(backend, cipher, name, &2u32, etag.as_deref()).await;
    assert_eq!(overwritten.unwrap(), Cas::Ok);
    let updated = NOTES
        .update(backend, cipher, name, |value: &mut u32| {
            *value += 1;
            Ok(Update::Write)
        })
        .await;
    assert_eq!(updated.unwrap(), 3);
    let (_, etag) = NOTES.get::<u32>(backend, cipher, name).await.unwrap();
    let index = SecondaryIndex::new("by", "value", Segment::Raw);
    let batch = put_with_index(
        backend,
        cipher,
        RowPut::new(&NOTES, name, &4u32, etag.as_deref()),
        PointerPut::new(&index, "four", &1u32, None),
    )
    .await;
    assert_eq!(batch.unwrap(), BatchOutcome::Applied);

    NOTES.delete(backend, cipher, name).await.unwrap();
    assert_eq!(NOTES.get::<u32>(backend, cipher, name).await.unwrap().0, None);
    NOTES.restore::<u32>(backend, cipher, name).await.unwrap();
    assert_eq!(NOTES.get::<u32>(backend, cipher, name).await.unwrap().0, Some(4));
}
}

/// Stores a blob as if the limit didn't exist, by renaming a shorter one.
async fn store_long_blob(backend: &dyn Backend, cipher: &Cipher, name: &str) {
    let source = Blob::new("source");
    assert_eq!(
        source.put(backend, cipher, "short", b"body", None).await.unwrap(),
        Cas::Ok
    );
    let (manifest, _) = source.head(backend, cipher, "short").await.unwrap();
    let manifest = manifest.unwrap();
    let part = |root: &str, name: &str| format!("{root}/.parts/{name}/{}/0000", manifest.generation);
    let (sealed, _) = backend.get(&part("source", "short")).await.unwrap();
    let body = cipher.open(&part("source", "short"), &sealed).unwrap();
    let key = part("docs", name);
    let sealed = cipher.seal(&key, &body, s3db::CompressionStrategy::None).unwrap();
    assert_eq!(backend.put_cas(&key, sealed, None).await.unwrap(), Cas::Ok);
    assert_eq!(
        put_json(backend, &DOCS.manifest_key(name).unwrap(), &manifest, None, cipher)
            .await
            .unwrap(),
        Cas::Ok
    );
}

#[tokio::test]
async fn a_blob_stored_under_a_longer_name_stays_usable() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = open(dir.path());
    let name = &long_name();
    store_long_blob(backend.as_ref(), &cipher, name).await;

    let (body, etag) = DOCS.get(&backend, &cipher, name).await.unwrap();
    assert_eq!(body.as_deref(), Some(&b"body"[..]));
    let created = DOCS.put(backend.as_ref(), &cipher, name, b"new", None).await;
    assert_eq!(created.unwrap(), Cas::Conflict);
    let overwritten = DOCS.put(backend.as_ref(), &cipher, name, b"new", etag.as_deref()).await;
    assert_eq!(overwritten.unwrap(), Cas::Ok);
    let deleted = DOCS.delete(backend.as_ref(), &cipher, name).await.unwrap();
    assert!(deleted.is_complete() && deleted.confirmed == 1, "{deleted:?}");
    assert!(list_all_keys(backend.as_ref(), "docs/").await.unwrap().is_empty());
}

/// Into a bucket that has none of it yet, where restoring is creating.
#[tokio::test]
async fn longer_names_can_be_backed_up_and_restored() {
    let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
    let (from, cipher) = open(dirs[0].path());
    let (to, _) = open(dirs[1].path());
    let name = &long_name();
    assert_eq!(
        put_json(from.as_ref(), &NOTES.key(name).unwrap(), &1u32, None, &cipher)
            .await
            .unwrap(),
        Cas::Ok
    );
    store_long_blob(from.as_ref(), &cipher, name).await;

    let (from_ref, to_ref) = (from.as_ref(), to.as_ref());
    backup_collection(
        Source::new(from_ref, &cipher),
        Destination::new(from_ref, &cipher),
        &NOTES,
        "one",
        BackupOptions::default(),
    )
    .await
    .unwrap();
    restore_collection(
        Source::new(from_ref, &cipher),
        Destination::new(to_ref, &cipher),
        &NOTES,
        "one",
        RestoreOptions::default(),
    )
    .await
    .unwrap();
    backup_blobs(
        BlobSource::new(&from, &cipher),
        Destination::new(from_ref, &cipher),
        &DOCS,
        "one",
    )
    .await
    .unwrap();
    restore_blobs(
        BlobSource::new(&from, &cipher),
        Destination::new(to_ref, &cipher),
        &DOCS,
        "one",
        RestoreOptions::default(),
    )
    .await
    .unwrap();

    assert_eq!(NOTES.get::<u32>(to_ref, &cipher, name).await.unwrap().0, Some(1));
    let (body, _) = DOCS.get(&to, &cipher, name).await.unwrap();
    assert_eq!(body.as_deref(), Some(&b"body"[..]));
}
