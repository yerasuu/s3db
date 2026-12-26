//! Blob manifests and parts that this crate didn't write, in a bucket without encryption:
//! what they name must never reach the parts of another blob.

use crate::faulty::Faulty;
use s3db::backup::{BlobSource, Destination, OnExisting, RestoreOptions, backup_blobs, restore_blobs};
use s3db::{
    Backend, Blob, BlobManifest, Cas, Cipher, ErrorKind, MIN_ORPHAN_PART_AGE, get_json, list_all_keys, put_json,
};
use std::path::Path;
use std::sync::Arc;

static DOCS: Blob = Blob::new("docs").with_part_bytes(4);
const NESTED_BODY: &[u8] = b"of the nested blob";
/// A name like any other, which also reads as a generation written long ago.
const DATED: &str = "2024-05";

async fn put(backend: &Arc<dyn Backend>, cipher: &Cipher, name: &str, body: &[u8]) {
    let cas = DOCS.put(backend.as_ref(), cipher, name, body, None).await.unwrap();
    assert_eq!(cas, Cas::Ok);
}

/// A bucket with the blob `a` and one named `nested`.
async fn bucket(root: &Path, nested: &str) -> (Arc<dyn Backend>, Arc<Cipher>) {
    let (backend, _) = Faulty::new(root);
    let backend: Arc<dyn Backend> = backend;
    let cipher = Arc::new(Cipher::disabled());
    put(&backend, &cipher, "a", b"own").await;
    put(&backend, &cipher, nested, NESTED_BODY).await;
    (backend, cipher)
}

async fn manifest(backend: &Arc<dyn Backend>, cipher: &Cipher, key: &str) -> (BlobManifest, Option<String>) {
    get_json(backend.as_ref(), key, cipher).await.unwrap()
}

/// Has the manifest at `key` name `generation`, and all else as in the one at `like`.
async fn forge(backend: &Arc<dyn Backend>, cipher: &Cipher, key: &str, like: &str, generation: &str) {
    let (mut forged, _) = manifest(backend, cipher, like).await;
    forged.generation = generation.to_string();
    let (_, etag) = backend.get(key).await.unwrap();
    let cas = put_json(backend.as_ref(), key, &forged, etag.as_deref(), cipher).await;
    assert_eq!(cas.unwrap(), Cas::Ok);
}

/// Every generation that is no generation of `a`, the one of `a/b` first.
async fn hostile_generations(backend: &Arc<dyn Backend>, cipher: &Cipher) -> Vec<String> {
    let nested = manifest(backend, cipher, "docs/a/b.json").await.0.generation;
    vec![
        format!("b/{nested}"),
        format!("../a/b/{nested}"),
        format!("b/{nested}/"),
        "..".to_string(),
        ".".to_string(),
        String::new(),
    ]
}

async fn assert_nested_is_whole(backend: &Arc<dyn Backend>, cipher: &Arc<Cipher>, name: &str, case: &str) {
    let read = DOCS.get(backend, cipher, name).await;
    let (body, _) = read.unwrap_or_else(|error| panic!("{case}: {error:#}"));
    assert_eq!(body.as_deref(), Some(NESTED_BODY), "{case}");
}

fn assert_corrupt<T>(result: anyhow::Result<T>, case: &str) {
    let error = result.err().unwrap_or_else(|| panic!("{case}: accepted"));
    assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{case}: {error:#}");
}

#[tokio::test]
async fn an_overwrite_never_removes_the_parts_of_a_nested_blob() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = bucket(dir.path(), "a/b").await;
    let mut generations = hostile_generations(&backend, &cipher).await;
    generations.push("b".to_string());
    for generation in generations {
        forge(&backend, &cipher, "docs/a.json", "docs/a.json", &generation).await;
        let (_, etag) = backend.get("docs/a.json").await.unwrap();
        // Whether it is refused is for the tests below.
        let _ = DOCS.put(backend.as_ref(), &cipher, "a", b"new", etag.as_deref()).await;
        assert_nested_is_whole(&backend, &cipher, "a/b", &generation).await;
    }
}

#[tokio::test]
async fn a_manifest_naming_the_parts_of_another_blob_is_corrupt() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = bucket(dir.path(), "a/b").await;
    for generation in hostile_generations(&backend, &cipher).await {
        forge(&backend, &cipher, "docs/a.json", "docs/a/b.json", &generation).await;
        let (_, etag) = backend.get("docs/a.json").await.unwrap();

        assert_corrupt(DOCS.get(&backend, &cipher, "a").await, &generation);
        assert_corrupt(DOCS.head(backend.as_ref(), &cipher, "a").await, &generation);
        let put = DOCS.put(backend.as_ref(), &cipher, "a", b"new", etag.as_deref());
        assert_corrupt(put.await, &generation);
        let sweep = DOCS.sweep_orphan_parts(backend.as_ref(), &cipher, "a", MIN_ORPHAN_PART_AGE);
        assert_corrupt(sweep.await, &generation);
        let sweep = DOCS.sweep_all_orphan_parts(backend.as_ref(), &cipher, MIN_ORPHAN_PART_AGE);
        let swept = sweep.await.unwrap();
        let left: Vec<_> = swept
            .unreadable
            .iter()
            .map(|left| (left.key.as_str(), left.kind))
            .collect();
        assert_eq!(left, [("docs/a.json", ErrorKind::Corrupt)], "{generation}");
        assert_eq!(swept.attempted, 0, "{generation}: {swept:?}");
        let source = BlobSource::new(&backend, &cipher);
        let backup = backup_blobs(source, Destination::new(backend.as_ref(), &cipher), &DOCS, "one");
        assert_corrupt(backup.await, &generation);
    }

    // The way out of it.
    assert!(DOCS.delete(backend.as_ref(), &cipher, "a").await.unwrap().is_complete());
    assert_nested_is_whole(&backend, &cipher, "a/b", "deleted").await;
    put(&backend, &cipher, "a", b"new").await;
    assert_eq!(
        DOCS.get(&backend, &cipher, "a").await.unwrap().0.as_deref(),
        Some(&b"new"[..])
    );
}

/// Neither from a backup nor over a bucket with such a manifest.
#[tokio::test]
async fn a_restore_refuses_a_manifest_naming_the_parts_of_another_blob() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = bucket(&dir.path().join("live"), "a/b").await;
    let destination = Destination::new(backend.as_ref(), &cipher);
    backup_blobs(BlobSource::new(&backend, &cipher), destination, &DOCS, "one")
        .await
        .unwrap();
    let keys = list_all_keys(backend.as_ref(), ".conf/backups/one/").await.unwrap();
    let held = keys.iter().find(|key| key.ends_with("/a.json")).unwrap();
    let held_nested = keys.iter().find(|key| key.ends_with("/a/b.json")).unwrap();

    // What is live, compared or written over, borrows the contents of the nested one.
    let (nested, _) = manifest(&backend, &cipher, "docs/a/b.json").await;
    forge(
        &backend,
        &cipher,
        "docs/a.json",
        "docs/a/b.json",
        &format!("b/{}", nested.generation),
    )
    .await;
    for on_existing in [OnExisting::Refuse, OnExisting::Overwrite] {
        let source = BlobSource::new(&backend, &cipher);
        let destination = Destination::new(backend.as_ref(), &cipher);
        let options = RestoreOptions::default().on_existing(on_existing);
        assert_corrupt(restore_blobs(source, destination, &DOCS, "one", options).await, "live");
    }

    let (nested, _) = manifest(&backend, &cipher, held_nested).await;
    let generation = format!("b/{}", nested.generation);
    forge(&backend, &cipher, held, held_nested, &generation).await;
    let (empty, _) = Faulty::new(&dir.path().join("empty"));
    let source = BlobSource::new(&backend, &cipher);
    let destination = Destination::new(empty.as_ref(), &cipher);
    let restored = restore_blobs(source, destination, &DOCS, "one", RestoreOptions::default()).await;
    assert_corrupt(restored, "backup");
}

/// A stray part right under the name of a nested blob makes that name a generation of `a`
/// too, and what is under it are still the parts of the other.
#[tokio::test]
async fn a_generation_named_as_a_nested_blob_is_removed_alone() {
    let nested = format!("a/{DATED}");
    let stray = format!("docs/.parts/{nested}/0000");
    for operation in ["put", "delete", "sweep", "sweep all"] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = bucket(dir.path(), &nested).await;
        assert_eq!(backend.put_cas(&stray, b"stray".to_vec(), None).await.unwrap(), Cas::Ok);
        if !operation.starts_with("sweep") {
            forge(&backend, &cipher, "docs/a.json", "docs/a.json", DATED).await;
        }
        let (_, etag) = backend.get("docs/a.json").await.unwrap();

        match operation {
            "put" => {
                let put = DOCS.put(backend.as_ref(), &cipher, "a", b"new", etag.as_deref());
                assert_eq!(put.await.unwrap(), Cas::Ok);
            }
            "delete" => {
                let report = DOCS.delete(backend.as_ref(), &cipher, "a").await.unwrap();
                assert!(report.is_complete() && report.confirmed == 1, "{report:?}");
            }
            "sweep" => {
                let sweep = DOCS.sweep_orphan_parts(backend.as_ref(), &cipher, "a", MIN_ORPHAN_PART_AGE);
                let report = sweep.await.unwrap();
                assert!(report.is_complete() && report.confirmed == 1, "{report:?}");
            }
            _ => {
                let sweep = DOCS.sweep_all_orphan_parts(backend.as_ref(), &cipher, MIN_ORPHAN_PART_AGE);
                let report = sweep.await.unwrap();
                assert!(report.is_complete() && report.confirmed == 1, "{report:?}");
            }
        }
        assert_nested_is_whole(&backend, &cipher, &nested, operation).await;
        assert_eq!(backend.get(&stray).await.unwrap().1, None, "{operation}");
    }
}
