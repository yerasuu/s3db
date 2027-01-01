//! A transaction record that names another as its own. Without encryption anyone
//! who can write to the bucket can store one, and a sweep acts on what it says.

use super::LocalBackend;
use super::faulty::{Fault, Faulty, Op};
use base64::Engine;
use s3db::{
    Backend, Cas, Cipher, ErrorKind, LocalEngine, LocalParams, UpdateOp, UpdateState, get_json, list_all_keys,
    put_json, recover_stale_updates, run_update, txn,
};
use serde_json::json;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

const KEY: &str = "data/a.json";
const UPDATES: &str = ".conf/txn-update/";
const STATUSES: [&str; 4] = ["Preparing", "Committed", "Applied", "Aborting"];

/// The forged records are from 1970, and the transactions they are after from now.
const MAX_AGE: Duration = Duration::from_secs(60);

fn lock_name(data_key: &str) -> String {
    let encoded = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(data_key);
    format!(".locks/{encoded}")
}

async fn store(backend: &dyn Backend, key: &str, record: &serde_json::Value) {
    let stored = put_json(backend, key, record, None, &Cipher::disabled()).await;
    assert_eq!(stored.unwrap(), Cas::Ok);
}

async fn contents(backend: &dyn Backend) -> Vec<(String, Vec<u8>)> {
    let mut objects = Vec::new();
    for key in list_all_keys(backend, "").await.unwrap() {
        let (body, _) = backend.get_uncached(&key).await.unwrap();
        objects.push((key, body));
    }
    objects
}

/// A bucket with an update to 2 of `KEY` that is committed and not written yet, and
/// its transaction id.
async fn with_committed_update(dir: &Path) -> (Arc<Faulty>, String) {
    let (backend, _) = Faulty::new(dir);
    let cipher = Cipher::disabled();
    assert_eq!(
        put_json(backend.as_ref(), KEY, &1u32, None, &cipher).await.unwrap(),
        Cas::Ok
    );
    let (_, etag) = get_json::<u32>(backend.as_ref(), KEY, &cipher).await.unwrap();
    let op = UpdateOp::update(KEY.into(), &2u32, &etag.unwrap()).unwrap();
    backend.next(Op::Put, KEY, Fault::Fail);
    let report = run_update(backend.as_ref(), &cipher, vec![op]).await.unwrap();
    assert_eq!(report.state, UpdateState::Unfinished);

    let records = list_all_keys(backend.as_ref(), UPDATES).await.unwrap();
    let record = records.iter().find(|key| !key.contains("/.locks/")).unwrap();
    let id = record.trim_start_matches(UPDATES).trim_end_matches(".json").to_string();
    (backend, id)
}

#[tokio::test]
async fn an_update_record_that_names_another_transaction_leaves_it_alone() {
    let cipher = Cipher::disabled();
    let dir = tempfile::tempdir().unwrap();
    let (backend, victim) = with_committed_update(dir.path()).await;
    let backend = backend.as_ref();
    let forged = format!("{UPDATES}forged.json");
    let op = json!({ "key": KEY, "value": 3, "expected_etag": null });
    for status in STATUSES {
        for txn_id in [&victim, &lock_name(KEY)] {
            let case = format!("{status}, {txn_id}");
            let record = json!({ "txn_id": txn_id, "status": status, "started_at_ms": 1, "ops": [&op] });
            store(backend, &forged, &record).await;
            let before = contents(backend).await;

            let swept = recover_stale_updates(backend, &cipher, MAX_AGE).await;

            assert_eq!(contents(backend).await, before, "{case}");
            let error = swept.expect_err(&case);
            assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{case}: {error:#}");
            assert!(format!("{error:#}").contains(&forged), "{case}: {error:#}");
            backend.delete(&forged).await.unwrap().ensure_complete().unwrap();
        }
    }

    // Neither does it keep the sweep from the transaction it names.
    let record = json!({ "txn_id": victim, "status": "Applied", "started_at_ms": 1, "ops": [op] });
    store(backend, &forged, &record).await;
    tokio::time::sleep(Duration::from_millis(5)).await;
    assert!(recover_stale_updates(backend, &cipher, Duration::ZERO).await.is_err());
    assert_eq!(get_json::<u32>(backend, KEY, &cipher).await.unwrap().0, 2);
    assert_eq!(list_all_keys(backend, ".conf/").await.unwrap(), [forged]);
}

/// The value of a committed write that can't be made is kept under the id.
#[tokio::test]
#[allow(deprecated)] // the engine that refuses the key
async fn an_update_record_that_names_another_transaction_sets_nothing_aside() {
    let dir = tempfile::tempdir().unwrap();
    let params = LocalParams::new(dir.path().to_string_lossy(), LocalEngine::Files);
    let backend = &LocalBackend::new(&params);
    // The engine reserves the key for its own counters.
    let reserved = "data/a.s3dbrev";
    let op = json!({ "key": reserved, "value": 3, "expected_etag": null });
    let record = json!({ "txn_id": "other", "status": "Committed", "started_at_ms": 1, "ops": [op] });
    store(backend, &format!("{UPDATES}forged.json"), &record).await;
    let lock = json!({ "txn_id": "other", "acquired_at_ms": 1 });
    store(backend, &format!("{UPDATES}{}.json", lock_name(reserved)), &lock).await;

    let swept = recover_stale_updates(backend, &Cipher::disabled(), MAX_AGE).await;

    let aside = list_all_keys(backend, ".conf/txn-update-aborted/").await.unwrap();
    assert!(aside.is_empty(), "{aside:?}");
    assert_eq!(ErrorKind::of(&swept.unwrap_err()), ErrorKind::Corrupt);
}

/// `recover_stale` goes by the key it listed, never by the id in the record.
#[tokio::test]
async fn a_create_record_that_names_another_transaction_leaves_it_alone() {
    let cipher = Cipher::disabled();
    let dir = tempfile::tempdir().unwrap();
    let (backend, _) = Faulty::new(dir.path());
    let backend = backend.as_ref();
    let now_ms = std::time::UNIX_EPOCH.elapsed().unwrap().as_millis() as u64;
    let live = json!({ "txn_id": "live", "status": "Preparing", "started_at_ms": now_ms, "ops": [] });
    store(backend, ".conf/txn/live.json", &live).await;
    store(backend, ".conf/txn-aborted/live.json", &json!({ "writes": [] })).await;
    let before = contents(backend).await;
    for status in ["Preparing", "Committed", "Aborting"] {
        let id = format!("forged-{status}");
        let forged = json!({ "txn_id": "live", "status": status, "started_at_ms": 1, "swept_at_ms": 1, "ops": [] });
        store(backend, &format!(".conf/txn/{id}.json"), &forged).await;

        let _ = txn::recover_stale(backend, &cipher, MAX_AGE).await.unwrap();

        let mut after = contents(backend).await;
        after.retain(|(key, _)| !key.contains("/forged-"));
        assert_eq!(after, before, "{status}");
    }
}
