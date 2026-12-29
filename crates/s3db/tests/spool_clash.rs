//! What [`SpooledBackend`] does with a write that the `files` engine can't store next to
//! what is there: an object at `a.json` and one at `a.json/b` need a file and a directory
//! of the same name.
#![allow(deprecated)]

use base64::Engine;
use s3db::blob::Blob;
use s3db::{
    Backend, Cas, Cipher, CipherAlgorithm, ErrorKind, LocalBackend, LocalEngine, LocalParams, RecoveryReport,
    SpooledBackend, list_all_keys,
};
use std::path::{Path, PathBuf};
use std::sync::Arc;

const UPPER: &str = "repos/a.json";
const LOWER: &str = "repos/a.json/b.json";

fn spooled(root: &Path) -> SpooledBackend {
    let params = LocalParams::new(root.join("data").to_string_lossy().into_owned(), LocalEngine::Files);
    SpooledBackend::new(Arc::new(LocalBackend::new(&params)), root.join("spool"))
}

async fn create(backend: &dyn Backend, key: &str) {
    let created = backend.put_cas(key, key.as_bytes().to_vec(), None).await;
    assert_eq!(created.unwrap(), Cas::Ok);
}

async fn enqueue(backend: &SpooledBackend, key: &str) {
    backend.enqueue(key, key.as_bytes().to_vec(), None).await.unwrap();
}

async fn assert_refused(backend: &dyn Backend, key: &str) {
    let error = backend.put_cas(key, key.as_bytes().to_vec(), None).await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Refused, "{error:#}");
}

async fn sweep(backend: &SpooledBackend) -> RecoveryReport {
    backend.recover_pending().await.unwrap()
}

fn set_aside(root: &Path) -> Vec<PathBuf> {
    match std::fs::read_dir(root.join("spool/rejected")) {
        Ok(entries) => entries.map(|entry| entry.unwrap().path()).collect(),
        Err(_) => Vec::new(),
    }
}

/// The caller has the answer, and the engine never removes a directory.
#[tokio::test]
async fn a_write_where_others_have_their_directory_is_not_queued() {
    let dir = tempfile::tempdir().unwrap();
    let backend = spooled(dir.path());
    create(&backend, LOWER).await;

    assert_refused(&backend, UPPER).await;

    assert_eq!(sweep(&backend).await, RecoveryReport::default());
    // Not even with nothing left in it.
    assert_eq!(backend.delete(LOWER).await.unwrap().confirmed, 1);
    assert_refused(&backend, UPPER).await;
    assert_eq!(sweep(&backend).await, RecoveryReport::default());
    assert_eq!(set_aside(dir.path()), Vec::<PathBuf>::new());
}

/// Deleting the object makes room for it, so the write is still owed.
#[tokio::test]
async fn a_queued_write_below_an_object_lands_once_that_is_deleted() {
    let dir = tempfile::tempdir().unwrap();
    let backend = spooled(dir.path());
    create(&backend, UPPER).await;

    enqueue(&backend, LOWER).await;

    let mut waiting = RecoveryReport::default();
    waiting.still_pending = 1;
    assert_eq!(sweep(&backend).await, waiting);
    assert_eq!(backend.get(UPPER).await.unwrap().0, UPPER.as_bytes());
    assert_eq!(backend.delete(UPPER).await.unwrap().confirmed, 1);
    let mut landed = RecoveryReport::default();
    landed.resolved = 1;
    assert_eq!(sweep(&backend).await, landed);
    assert_eq!(backend.get(LOWER).await.unwrap().0, LOWER.as_bytes());
    assert_eq!(sweep(&backend).await, RecoveryReport::default());
}

/// Nobody is there to get the refusal, so the value is kept for a person.
#[tokio::test]
async fn a_queued_write_whose_place_becomes_a_directory_is_set_aside() {
    let dir = tempfile::tempdir().unwrap();
    let backend = spooled(dir.path());
    create(&backend, UPPER).await;
    enqueue(&backend, LOWER).await;
    assert_eq!(backend.delete(UPPER).await.unwrap().confirmed, 1);
    let below = format!("{LOWER}/c.json");
    create(&backend, &below).await;

    let mut report = RecoveryReport::default();
    report.set_aside = 1;
    assert_eq!(sweep(&backend).await, report);

    assert_eq!(sweep(&backend).await, RecoveryReport::default());
    assert_eq!(list_all_keys(&backend, "").await.unwrap(), [below]);
    let files = set_aside(dir.path());
    assert_eq!(files.len(), 1);
    let write: serde_json::Value = serde_json::from_slice(&std::fs::read(&files[0]).unwrap()).unwrap();
    let body = base64::engine::general_purpose::STANDARD.encode(LOWER);
    assert_eq!(
        (&write["key"], &write["expected_etag"], &write["body"]),
        (&LOWER.into(), &serde_json::Value::Null, &body.into())
    );
}

/// `Blob::put` removes the parts it wrote when the manifest is refused, so a manifest
/// that landed later would name parts that are gone.
#[tokio::test]
async fn a_refused_blob_does_not_come_back_without_its_parts() {
    let cipher = Cipher::from_key(&[7; 32], CipherAlgorithm::default());
    let blobs = Blob::new("blobs");
    for [first, second] in [["a", "a.json/b"], ["a.json/b", "a"]] {
        let dir = tempfile::tempdir().unwrap();
        let backend = spooled(dir.path());
        assert_eq!(blobs.put(&backend, &cipher, first, b"1", None).await.unwrap(), Cas::Ok);
        let refused = blobs.put(&backend, &cipher, second, b"2", None).await.unwrap_err();
        assert_eq!(ErrorKind::of(&refused), ErrorKind::Refused, "{refused:#}");
        assert!(blobs.delete(&backend, &cipher, first).await.unwrap().is_complete());

        assert_eq!(sweep(&backend).await, RecoveryReport::default(), "{second}");

        assert_eq!(list_all_keys(&backend, "").await.unwrap(), Vec::<String>::new());
    }
}
