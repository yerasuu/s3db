//! Transactions on the `files` engine naming keys it can't create: they have to
//! fail whole, and nothing they leave may outlast a sweep.
#![allow(deprecated)]

use base64::Engine;
use s3db::txn::{self, TxnOp};
use s3db::{
    Backend, Cas, Cipher, CipherAlgorithm, LocalBackend, LocalEngine, LocalParams, put_json, recover_stale_updates,
};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

const MAX_AGE: Duration = Duration::from_millis(1);

fn files(root: &Path) -> Arc<dyn Backend> {
    Arc::new(LocalBackend::new(&LocalParams {
        bucket: root.to_string_lossy().into_owned(),
        engine: LocalEngine::Files,
    }))
}

fn cipher() -> Cipher {
    Cipher::from_key(&[7; 32], CipherAlgorithm::default())
}

async fn keys(backend: &dyn Backend) -> Vec<String> {
    let listed = backend.list_prefix("").await.unwrap();
    listed.into_iter().map(|(key, _)| key).collect()
}

/// The sweeps only take records older than `MAX_AGE`, hence the wait.
async fn sweep(backend: &dyn Backend) -> usize {
    tokio::time::sleep(Duration::from_millis(5)).await;
    txn::recover_stale(backend, &cipher(), MAX_AGE).await.unwrap()
}

async fn sweep_updates(backend: &dyn Backend) -> usize {
    tokio::time::sleep(Duration::from_millis(5)).await;
    recover_stale_updates(backend, &cipher(), MAX_AGE).await.unwrap()
}

/// A `run` that fails on `key` is undone by the sweep, which then forgets it.
async fn assert_run_is_undone(key: &str) {
    let dir = tempfile::tempdir().unwrap();
    let backend = files(dir.path());
    // Sorts before every key tested, so it is written by the time one fails.
    let ops = vec![
        TxnOp::create("!first".into(), &1i64).unwrap(),
        TxnOp::create(key.into(), &2i64).unwrap(),
    ];
    assert!(txn::run(&*backend, &cipher(), ops).await.is_err(), "{key:?}");
    assert_eq!(sweep(&*backend).await, 1, "{key:?}");
    assert_eq!(sweep(&*backend).await, 0, "{key:?}");
    assert_eq!(keys(&*backend).await, [""; 0], "{key:?}");
}

/// What v0.7.0 leaves of a `run_update` creating `keys`, all of them locked.
async fn leave_update(backend: &dyn Backend, status: &str, keys: &[&str]) {
    let ops: Vec<_> = keys
        .iter()
        .map(|key| serde_json::json!({ "key": key, "value": 1, "expected_etag": null }))
        .collect();
    let record = serde_json::json!({ "txn_id": "00", "status": status, "started_at_ms": 1, "ops": ops });
    let stored = put_json(backend, ".conf/txn-update/00.json", &record, None, &cipher()).await;
    assert_eq!(stored.unwrap(), Cas::Ok);
    for key in keys {
        let lock = serde_json::json!({ "txn_id": "00", "acquired_at_ms": 1 });
        let encoded = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(key);
        let lock_key = format!(".conf/txn-update/.locks/{encoded}.json");
        let stored = put_json(backend, &lock_key, &lock, None, &cipher()).await;
        assert_eq!(stored.unwrap(), Cas::Ok);
    }
}

#[tokio::test]
async fn a_run_with_a_key_outside_the_bucket_is_undone() {
    assert_run_is_undone("../x").await;
}

#[tokio::test]
async fn a_run_with_a_reserved_or_aliased_key_is_undone() {
    for key in ["data/x.s3dbrev", "data//b"] {
        assert_run_is_undone(key).await;
    }
}

/// Its other keys are still owed their values.
#[tokio::test]
async fn a_committed_update_with_a_refused_key_is_finished_without_it() {
    let dir = tempfile::tempdir().unwrap();
    let backend = files(dir.path());
    leave_update(&*backend, "Committed", &["data/x.s3dbrev", "data/z"]).await;

    assert_eq!(sweep_updates(&*backend).await, 1);
    assert_eq!(keys(&*backend).await, ["data/z"]);
}
