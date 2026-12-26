//! Transactions on the `files` engine naming keys it can't create: they have to
//! fail whole, and nothing they leave may outlast a sweep.
#![allow(deprecated)]

use base64::Engine;
use s3db::txn::{self, TxnOp};
use s3db::{
    Backend, Cas, Cipher, CipherAlgorithm, LocalBackend, LocalEngine, LocalParams, NoopMetrics, ResilienceConfig,
    SpooledBackend, UpdateOp, build_resilient_backend, get_json, put_json, recover_stale_updates, run_update,
};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

const MAX_AGE: Duration = Duration::from_millis(1);
/// Where the first op of the update that [`leave_update`] leaves is set aside.
const ASIDE: &str = ".conf/txn-update-aborted/00-0.json";

fn files(root: &Path) -> Arc<dyn Backend> {
    Arc::new(LocalBackend::new(&LocalParams::new(
        root.to_string_lossy().into_owned(),
        LocalEngine::Files,
    )))
}

fn cipher() -> Cipher {
    Cipher::from_key(&[7; 32], CipherAlgorithm::default())
}

async fn keys(backend: &dyn Backend) -> Vec<String> {
    let listed = backend.list_prefix("").await.unwrap();
    listed.into_iter().map(|(key, _)| key).collect()
}

async fn number(backend: &dyn Backend, key: &str) -> i64 {
    get_json::<i64>(backend, key, &cipher()).await.unwrap().0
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

fn bare_and_decorated(root: &Path, spool: &Path) -> [Arc<dyn Backend>; 2] {
    let backend = files(root);
    let config = {
        let mut built = ResilienceConfig::default();
        built.local_dir = spool.into();
        built
    };
    let stack = build_resilient_backend(backend.clone(), config, Arc::new(NoopMetrics));
    [backend, stack.backend]
}

/// A `run_update` creating `key` fails with nothing left, sweep or no sweep,
/// both on the bare driver and through the decorators.
async fn assert_update_writes_nothing(key: &str) {
    let dir = tempfile::tempdir().unwrap();
    let spool = tempfile::tempdir().unwrap();
    for backend in bare_and_decorated(dir.path(), spool.path()) {
        let ops = vec![
            UpdateOp::create("!first".into(), &1i64).unwrap(),
            UpdateOp::create(key.into(), &2i64).unwrap(),
        ];
        assert!(run_update(&*backend, &cipher(), ops).await.is_err(), "{key:?}");
        assert_eq!(keys(&*backend).await, [""; 0], "{key:?}");
    }
}

/// What v0.7.0 leaves of a `run_update` creating `keys`, all of them locked but
/// those whose lock can't be stored.
async fn leave_update(backend: &dyn Backend, status: &str, keys: &[&str]) {
    let ops: Vec<_> = keys
        .iter()
        .map(|key| serde_json::json!({ "key": key, "value": 1, "expected_etag": null }))
        .collect();
    let record = serde_json::json!({ "txn_id": "00", "status": status, "started_at_ms": 1, "ops": ops });
    let stored = put_json(backend, ".conf/txn-update/00.json", &record, None, &cipher()).await;
    assert_eq!(stored.unwrap(), Cas::Ok);
    for key in keys.iter().filter(|key| key.len() <= 180) {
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

#[tokio::test]
async fn an_update_creating_a_key_the_engine_refuses_writes_nothing() {
    for key in ["../x", "data/x.s3dbrev", "x.s3dblock/y", ".s3db-etag-floor", "data//b"] {
        assert_update_writes_nothing(key).await;
    }
}

/// The key and the value set aside for the op at `index`.
async fn set_aside(backend: &dyn Backend, index: usize) -> (String, i64) {
    let key = format!(".conf/txn-update-aborted/00-{index}.json");
    let (aside, _) = get_json::<serde_json::Value>(backend, &key, &cipher()).await.unwrap();
    let op = &aside["op"];
    (op["key"].as_str().unwrap().into(), op["value"].as_i64().unwrap())
}

/// Its other keys are still owed their values.
#[tokio::test]
async fn a_committed_value_with_a_refused_key_is_set_aside() {
    let dir = tempfile::tempdir().unwrap();
    let backend = files(dir.path());
    leave_update(&*backend, "Committed", &["data/x.s3dbrev", "data/z"]).await;

    assert_eq!(sweep_updates(&*backend).await, 1);
    assert_eq!(keys(&*backend).await, [ASIDE, "data/z"]);
    assert_eq!(set_aside(&*backend, 0).await, ("data/x.s3dbrev".into(), 1));
}

/// While another key holds up the update, every sweep goes over all of them.
#[tokio::test]
async fn a_value_set_aside_and_resolved_does_not_come_back() {
    let dir = tempfile::tempdir().unwrap();
    let backend = files(dir.path());
    let backend = &*backend;
    assert_eq!(
        put_json(backend, "data/m", &7i64, None, &cipher()).await.unwrap(),
        Cas::Ok
    );
    leave_update(backend, "Committed", &["data//b", "data/m/x"]).await;

    tokio::time::sleep(Duration::from_millis(5)).await;
    assert!(recover_stale_updates(backend, &cipher(), MAX_AGE).await.is_err());
    assert_eq!(set_aside(backend, 0).await, ("data//b".into(), 1));
    backend.delete(ASIDE).await.unwrap().ensure_complete().unwrap();
    assert!(recover_stale_updates(backend, &cipher(), MAX_AGE).await.is_err());

    backend.delete("data/m").await.unwrap().ensure_complete().unwrap();
    assert_eq!(sweep_updates(backend).await, 1);
    assert_eq!(keys(backend).await, ["data/m/x"]);
}

/// Its lock's name doesn't fit either, so no lock says that it is still owed.
#[cfg(unix)]
#[tokio::test]
async fn a_committed_value_with_a_name_too_long_is_set_aside() {
    let dir = tempfile::tempdir().unwrap();
    let backend = files(dir.path());
    let long = "k".repeat(300);
    leave_update(&*backend, "Committed", &["data/z", &long]).await;

    assert_eq!(sweep_updates(&*backend).await, 1);
    assert_eq!(set_aside(&*backend, 1).await, (long, 1));
    assert_eq!(number(&*backend, "data/z").await, 1);
}

/// `data//b` reads as `data/b`, whose value isn't this transaction's to replace.
#[tokio::test]
async fn finishing_an_update_does_not_write_through_an_alias() {
    let dir = tempfile::tempdir().unwrap();
    let backend = files(dir.path());
    assert_eq!(
        put_json(&*backend, "data/b", &7i64, None, &cipher()).await.unwrap(),
        Cas::Ok
    );
    leave_update(&*backend, "Committed", &["data//b", "data/z"]).await;

    assert_eq!(sweep_updates(&*backend).await, 1);
    assert_eq!(keys(&*backend).await, [ASIDE, "data/b", "data/z"]);
    assert_eq!(number(&*backend, "data/b").await, 7);
    assert_eq!(set_aside(&*backend, 0).await, ("data//b".into(), 1));
}

/// Stored by a release that accepted the name: replacing it still works.
#[tokio::test]
async fn an_update_of_a_key_stored_under_a_reserved_name_is_applied() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("x.s3dblock"), b"old").unwrap();
    std::fs::write(dir.path().join("x.s3dblock.s3dbrev"), "7").unwrap();
    let backend = files(dir.path());
    let ops = vec![UpdateOp::update("x.s3dblock".into(), &2i64, "7").unwrap()];
    assert!(run_update(&*backend, &cipher(), ops).await.unwrap().is_committed());
    assert_eq!(number(&*backend, "x.s3dblock").await, 2);
}

/// A file name takes 255 bytes, the lock file's suffix included.
#[cfg(unix)]
#[tokio::test]
async fn a_run_with_a_name_too_long_for_the_file_system_is_undone() {
    let long = "k".repeat(247);
    for key in [
        long.clone(),
        format!("{}/k", "d".repeat(256)),
        format!("{}.s3dbrev", "k".repeat(240)),
        "data/nul\0".to_string(),
    ] {
        assert_run_is_undone(&key).await;
    }
}

/// The key itself fits, but not its lock's, which holds it in base64.
#[cfg(unix)]
#[tokio::test]
async fn an_update_whose_lock_has_a_name_too_long_leaves_nothing_behind() {
    let dir = tempfile::tempdir().unwrap();
    let backend = files(dir.path());
    let longest = vec![UpdateOp::create("k".repeat(180), &1i64).unwrap()];
    assert!(run_update(&*backend, &cipher(), longest).await.unwrap().is_committed());

    assert_update_writes_nothing(&"k".repeat(181)).await;
    assert_update_writes_nothing("data/nul\0").await;
}

#[cfg(unix)]
#[tokio::test]
async fn a_dead_update_whose_lock_has_a_name_too_long_is_rolled_back() {
    let dir = tempfile::tempdir().unwrap();
    let backend = files(dir.path());
    leave_update(&*backend, "Preparing", &["data/a", &"k".repeat(181)]).await;

    assert_eq!(sweep_updates(&*backend).await, 1);
    assert_eq!(keys(&*backend).await, [""; 0]);
}

/// On disk a path is a file or a directory, never both.
#[tokio::test]
async fn an_update_creating_a_key_below_another_writes_nothing() {
    for (upper, lower) in [("data/a", "data/a/b"), ("data/a", "data/a/b/c"), ("!first", "!first/b")] {
        let dir = tempfile::tempdir().unwrap();
        let spool = tempfile::tempdir().unwrap();
        for backend in bare_and_decorated(dir.path(), spool.path()) {
            let ops = [upper, "data/a.x", lower].map(|key| UpdateOp::create(key.into(), &1i64).unwrap());
            assert!(run_update(&*backend, &cipher(), ops.into()).await.is_err(), "{lower}");
            assert_eq!(keys(&*backend).await, [""; 0], "{lower}");
        }
    }
}

#[tokio::test]
async fn an_update_clashing_with_a_stored_key_writes_nothing() {
    for (stored, key) in [
        ("data/a", "data/a/b"),
        ("data/a", "data/a/b/c"),
        ("data/a/b", "data/a"),
        ("data/a/b/c", "data/a"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let spool = tempfile::tempdir().unwrap();
        for backend in bare_and_decorated(dir.path(), spool.path()) {
            // The backends share the directory: only the first finds the name free.
            let _ = put_json(&*backend, stored, &7i64, None, &cipher()).await.unwrap();
            let ops = ["!first", key].map(|key| UpdateOp::create(key.into(), &1i64).unwrap());
            assert!(run_update(&*backend, &cipher(), ops.into()).await.is_err(), "{key}");
            assert_eq!(keys(&*backend).await, [stored], "{key}");
            assert_eq!(number(&*backend, stored).await, 7, "{key}");
        }
    }
}

/// The key that is in the way is somebody else's, and stays.
#[tokio::test]
async fn a_run_clashing_with_a_stored_key_is_undone() {
    for (stored, key) in [
        ("data/a", "data/a/b"),
        ("data/a", "data/a/b/c"),
        ("data/a", "data/a/x.s3dbrev"),
        ("data/a/b", "data/a"),
        ("data/a/b/c", "data/a/b"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let backend = files(dir.path());
        assert_eq!(
            put_json(&*backend, stored, &7i64, None, &cipher()).await.unwrap(),
            Cas::Ok
        );
        let ops = ["!first", key].map(|key| TxnOp::create(key.into(), &1i64).unwrap());
        assert!(txn::run(&*backend, &cipher(), ops.into()).await.is_err(), "{key}");

        assert_eq!(sweep(&*backend).await, 1, "{key}");
        assert_eq!(sweep(&*backend).await, 0, "{key}");
        assert_eq!(keys(&*backend).await, [stored], "{key}");
        assert_eq!(number(&*backend, stored).await, 7, "{key}");
    }
}

#[tokio::test]
async fn a_run_creating_a_key_below_another_is_undone() {
    let dir = tempfile::tempdir().unwrap();
    let backend = files(dir.path());
    let ops = ["data/a", "data/a/b"].map(|key| TxnOp::create(key.into(), &1i64).unwrap());
    assert!(txn::run(&*backend, &cipher(), ops.into()).await.is_err());
    assert_eq!(sweep(&*backend).await, 1);
    assert_eq!(sweep(&*backend).await, 0);
    assert_eq!(keys(&*backend).await, [""; 0]);
}

/// Its value is kept until it can be written, which here takes a delete.
#[tokio::test]
async fn a_committed_update_blocked_by_a_stored_key_keeps_its_value() {
    let dir = tempfile::tempdir().unwrap();
    let backend = files(dir.path());
    assert_eq!(
        put_json(&*backend, "data/a", &7i64, None, &cipher()).await.unwrap(),
        Cas::Ok
    );
    leave_update(&*backend, "Committed", &["data/a/b"]).await;

    tokio::time::sleep(Duration::from_millis(5)).await;
    assert!(recover_stale_updates(&*backend, &cipher(), MAX_AGE).await.is_err());
    assert_eq!(number(&*backend, "data/a").await, 7);

    backend.delete("data/a").await.unwrap().ensure_complete().unwrap();
    assert_eq!(sweep_updates(&*backend).await, 1);
    assert_eq!(keys(&*backend).await, ["data/a/b"]);
    assert_eq!(number(&*backend, "data/a/b").await, 1);
}

/// One key that can't be written yet holds up neither the others nor, on every
/// later sweep, what is done with them afterwards.
#[tokio::test]
async fn a_blocked_key_does_not_hold_up_the_rest_of_its_update() {
    let dir = tempfile::tempdir().unwrap();
    let backend = files(dir.path());
    let backend = &*backend;
    assert_eq!(
        put_json(backend, "data/m", &7i64, None, &cipher()).await.unwrap(),
        Cas::Ok
    );
    leave_update(backend, "Committed", &["data/a", "data/b", "data/m/x", "data/z"]).await;

    tokio::time::sleep(Duration::from_millis(5)).await;
    assert!(recover_stale_updates(backend, &cipher(), MAX_AGE).await.is_err());
    for (key, value) in [("data/a", 1), ("data/b", 1), ("data/m", 7), ("data/z", 1)] {
        assert_eq!(number(backend, key).await, value, "{key}");
    }
    let blocked = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode("data/m/x");
    let kept = [
        format!(".conf/txn-update/.locks/{blocked}.json"),
        ".conf/txn-update/00.json".to_string(),
    ];
    let left = backend.list_prefix(".conf/txn-update/").await.unwrap();
    assert_eq!(left.into_iter().map(|(key, _)| key).collect::<Vec<_>>(), kept);

    // A plain write, a delete and another transaction.
    let etag = backend.get("data/a").await.unwrap().1;
    let stored = put_json(backend, "data/a", &5i64, etag.as_deref(), &cipher()).await;
    assert_eq!(stored.unwrap(), Cas::Ok);
    backend.delete("data/b").await.unwrap().ensure_complete().unwrap();
    let etag = backend.get("data/z").await.unwrap().1.unwrap();
    let newer = vec![UpdateOp::update("data/z".into(), &6i64, &etag).unwrap()];
    assert!(run_update(backend, &cipher(), newer).await.unwrap().is_committed());
    assert!(recover_stale_updates(backend, &cipher(), MAX_AGE).await.is_err());

    backend.delete("data/m").await.unwrap().ensure_complete().unwrap();
    assert_eq!(sweep_updates(backend).await, 1);
    assert_eq!(keys(backend).await, ["data/a", "data/m/x", "data/z"]);
    for (key, value) in [("data/a", 5), ("data/m/x", 1), ("data/z", 6)] {
        assert_eq!(number(backend, key).await, value, "{key}");
    }
}

/// Deleting what is in the way wouldn't help: its directory stays.
#[tokio::test]
async fn a_committed_value_blocked_by_a_directory_is_set_aside() {
    for deleted in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let spool = tempfile::tempdir().unwrap();
        for (round, backend) in bare_and_decorated(dir.path(), spool.path()).iter().enumerate() {
            let backend = &**backend;
            let stored = format!("data/{round}/b");
            let blocked = format!("data/{round}");
            assert_eq!(
                put_json(backend, &stored, &7i64, None, &cipher()).await.unwrap(),
                Cas::Ok
            );
            if deleted {
                backend.delete(&stored).await.unwrap().ensure_complete().unwrap();
            }
            leave_update(backend, "Committed", &[&blocked, "data/z"]).await;

            assert_eq!(sweep_updates(backend).await, 1);
            assert_eq!(sweep_updates(backend).await, 0);
            assert_eq!(set_aside(backend, 0).await, (blocked, 1));
            let mut left = vec![ASIDE.to_string(), "data/z".to_string()];
            if !deleted {
                left.insert(1, stored.clone());
                assert_eq!(number(backend, &stored).await, 7);
            }
            assert_eq!(keys(backend).await, left);
            for key in left {
                backend.delete(&key).await.unwrap().ensure_complete().unwrap();
            }
        }
    }
}

#[tokio::test]
async fn of_two_committed_keys_that_clash_the_lower_one_is_set_aside() {
    for lower in ["data/a/b", "data/a/b/c"] {
        let dir = tempfile::tempdir().unwrap();
        let backend = files(dir.path());
        leave_update(&*backend, "Committed", &["data/a", "data/a.x", lower]).await;

        assert_eq!(sweep_updates(&*backend).await, 1);
        assert_eq!(sweep_updates(&*backend).await, 0);
        let aside = ".conf/txn-update-aborted/00-2.json";
        assert_eq!(keys(&*backend).await, [aside, "data/a", "data/a.x"]);
        assert_eq!(set_aside(&*backend, 2).await, (lower.into(), 1));
    }
}

/// With the upper one set aside, nothing is in the way of the lower one.
#[tokio::test]
async fn a_key_below_one_that_was_set_aside_is_written() {
    let dir = tempfile::tempdir().unwrap();
    let backend = files(dir.path());
    assert_eq!(
        put_json(&*backend, "data/a/x", &7i64, None, &cipher()).await.unwrap(),
        Cas::Ok
    );
    leave_update(&*backend, "Committed", &["data/a", "data/a/b"]).await;

    assert_eq!(sweep_updates(&*backend).await, 1);
    assert_eq!(keys(&*backend).await, [ASIDE, "data/a/b", "data/a/x"]);
    assert_eq!(set_aside(&*backend, 0).await, ("data/a".into(), 1));
    assert_eq!(number(&*backend, "data/a/b").await, 1);
}

/// It would be in the way of the replay of a spool as well, which had it queued
/// for whenever the directory went.
#[tokio::test]
async fn a_value_set_aside_is_not_left_in_the_spool() {
    let dir = tempfile::tempdir().unwrap();
    let spool = tempfile::tempdir().unwrap();
    let backend = SpooledBackend::new(files(dir.path()), spool.path());
    assert_eq!(
        put_json(&backend, "data/a/x", &7i64, None, &cipher()).await.unwrap(),
        Cas::Ok
    );
    leave_update(&backend, "Committed", &["data/a"]).await;

    assert_eq!(sweep_updates(&backend).await, 1);
    assert_eq!(set_aside(&backend, 0).await, ("data/a".into(), 1));
    assert_eq!(backend.recover_pending().await.unwrap().still_pending, 0);
}
