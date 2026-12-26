//! Keys whose files only just fit in the longest path, on the `files` engine: a
//! write goes through a temporary file, whose name is longer than that of a key
//! ending in a short part, its lock's included.
#![cfg(target_os = "linux")] // the limit counted on here is that of its paths
#![allow(deprecated)]

use s3db::txn::{self, TxnOp};
use s3db::{
    Backend, Cas, Cipher, CipherAlgorithm, ErrorKind, LocalBackend, LocalEngine, LocalParams, RetryBackend,
    SpooledBackend, UpdateOp, recover_stale_updates, run_update,
};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

/// Longest path Linux opens, in bytes.
const MAX_PATH: usize = 4095;
/// What the engine adds to a key for its lock.
const LOCK: &str = ".s3dblock";

fn files(root: &Path) -> Arc<dyn Backend> {
    Arc::new(LocalBackend::new(&LocalParams::new(
        root.to_string_lossy().into_owned(),
        LocalEngine::Files,
    )))
}

fn cipher() -> Cipher {
    Cipher::from_key(&[7; 32], CipherAlgorithm::default())
}

/// A key ending in `last` whose lock file has the longest path there is in `root`.
fn longest_key(root: &Path, last: &str) -> String {
    let mut missing = MAX_PATH - root.as_os_str().len() - 1 - last.len() - LOCK.len();
    let mut key = String::new();
    while missing > 0 {
        // A part and its slash, never leaving just one byte for the next.
        let step = if missing > 202 { 200 } else { missing };
        key.push_str(&"d".repeat(step - 1));
        key.push('/');
        missing -= step;
    }
    key + last
}

fn assert_refused(error: &anyhow::Error, case: &str) {
    assert!(s3db::backend::is_permanent(error), "{case}: {error:#}");
    assert_eq!(ErrorKind::of(error), ErrorKind::Refused, "{case}: {error:#}");
}

async fn stored(backend: &dyn Backend) -> Vec<(String, u64)> {
    backend.list_prefix("").await.unwrap()
}

#[tokio::test]
async fn a_write_with_no_room_for_its_temporary_file_is_refused_and_not_retried() {
    let dir = tempfile::tempdir().unwrap();
    // A backoff no test could sit through: any retry runs into the timeout.
    let backend = RetryBackend::new(files(dir.path()), 8, Duration::from_secs(3600));
    for last in ["k", "sixsix"] {
        let key = longest_key(dir.path(), last);
        let put = tokio::time::timeout(Duration::from_secs(30), backend.put_cas(&key, b"x".to_vec(), None));
        let error = put.await.expect("a refused key was retried").unwrap_err();
        assert_refused(&error, last);
        assert_eq!(backend.get(&key).await.unwrap(), (Vec::new(), None), "{last}");
    }
    assert_eq!(stored(&backend).await, []);

    let fits = longest_key(dir.path(), "seven77");
    assert_eq!(backend.put_cas(&fits, b"x".to_vec(), None).await.unwrap(), Cas::Ok);
    assert_eq!(backend.get(&fits).await.unwrap().0, b"x");
}

/// The temporary file is created by its absolute path, the others are not.
#[tokio::test]
async fn a_relative_bucket_leaves_less_room() {
    let dir = tempfile::tempdir().unwrap();
    let up = std::env::current_dir().unwrap().components().count() - 1;
    let relative = "../".repeat(up) + dir.path().strip_prefix("/").unwrap().to_str().unwrap();
    let root = PathBuf::from(relative);
    let key = longest_key(&root, "longer_than_seven");

    let error = files(&root).put_cas(&key, b"x".to_vec(), None).await.unwrap_err();

    assert_refused(&error, "relative");
}

#[cfg(feature = "streaming")]
#[tokio::test]
async fn a_streamed_write_with_no_room_for_its_temporary_file_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let source = tempfile::NamedTempFile::new().unwrap();
    let backend = files(dir.path());

    let put = backend.put_stream(&longest_key(dir.path(), "k"), source.path()).await;

    assert_refused(&put.unwrap_err(), "streamed");
    assert_eq!(stored(&*backend).await, []);
}

#[tokio::test]
async fn a_write_with_no_room_for_its_temporary_file_is_not_queued() {
    let dir = tempfile::tempdir().unwrap();
    let spool = tempfile::tempdir().unwrap();
    let spooled = SpooledBackend::new(files(dir.path()), spool.path().join("spool"));

    let key = longest_key(dir.path(), "k");
    assert!(spooled.put_cas(&key, b"x".to_vec(), None).await.is_err());

    let report = spooled.recover_pending().await.unwrap();
    assert_eq!((report.still_pending, report.set_aside), (0, 0));
}

/// Past its commit point an update can't turn back.
#[tokio::test]
async fn an_update_with_no_room_for_a_temporary_file_writes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let backend = files(dir.path());
    let keys = ["!first".to_string(), longest_key(dir.path(), "k")];
    let ops = keys.map(|key| UpdateOp::create(key, &1i64).unwrap());

    let error = run_update(&*backend, &cipher(), ops.into()).await.unwrap_err();

    assert_refused(&error, "update");
    assert_eq!(stored(&*backend).await, []);
}

/// As in a bucket moved to a longer path, where what fitted no longer does.
#[tokio::test]
async fn an_update_replacing_a_value_with_no_room_for_a_temporary_file_writes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let short = dir.path().join("b");
    let key = longest_key(&short, "seven77").replace("seven77", "k");
    assert_eq!(files(&short).put_cas(&key, b"x".to_vec(), None).await.unwrap(), Cas::Ok);
    let long = dir.path().join("bucket7");
    std::fs::rename(&short, &long).unwrap();
    let backend = files(&long);
    let before = backend.get(&key).await.unwrap();
    assert!(before.1.is_some());
    let ops = vec![
        UpdateOp::create("!first".into(), &1i64).unwrap(),
        UpdateOp::update(key.clone(), &2i64, before.1.as_deref().unwrap()).unwrap(),
    ];

    let error = run_update(&*backend, &cipher(), ops).await.unwrap_err();

    assert_refused(&error, "update");
    tokio::time::sleep(Duration::from_millis(5)).await;
    assert_eq!(
        recover_stale_updates(&*backend, &cipher(), Duration::from_millis(1))
            .await
            .unwrap(),
        1
    );
    assert_eq!(stored(&*backend).await, [(key.clone(), 1)]);
    assert_eq!(backend.get(&key).await.unwrap(), before);
}

#[tokio::test]
async fn a_run_with_no_room_for_a_temporary_file_is_undone() {
    let dir = tempfile::tempdir().unwrap();
    let backend = files(dir.path());
    let keys = ["!first".to_string(), longest_key(dir.path(), "k")];
    let ops = keys.map(|key| TxnOp::create(key, &1i64).unwrap());

    let error = txn::run(&*backend, &cipher(), ops.into()).await.unwrap_err();

    assert_refused(&error, "run");
    // The record of what a sweep undid goes with the next one.
    for undone in [1, 0] {
        tokio::time::sleep(Duration::from_millis(5)).await;
        let swept = txn::recover_stale(&*backend, &cipher(), Duration::from_millis(1)).await;
        assert_eq!(swept.unwrap(), undone);
    }
    assert_eq!(stored(&*backend).await, []);
}
