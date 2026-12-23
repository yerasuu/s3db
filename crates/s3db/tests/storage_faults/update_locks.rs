use crate::faulty::{Fault, Faulty, Op};
use base64::Engine;
use s3db::{
    Backend, Cipher, SpooledBackend, UpdateOp, get_json, list_all_keys, put_json, recover_stale_updates, run_update,
};
use serde::Serialize;
use std::time::Duration;

const KEY: &str = "data/a.json";
const BOOKKEEPING: &str = ".conf/txn-update/";

/// A lock as `run_update` stores it.
#[derive(Serialize)]
struct Lock {
    txn_id: String,
    acquired_at_ms: u64,
}

fn lock_key(data_key: &str) -> String {
    let encoded = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(data_key);
    format!("{BOOKKEEPING}.locks/{encoded}.json")
}

async fn update_op(backend: &dyn Backend, cipher: &Cipher) -> UpdateOp {
    put_json(backend, KEY, &1u32, None, cipher).await.unwrap();
    let (_, etag) = get_json::<u32>(backend, KEY, cipher).await.unwrap();
    UpdateOp::update(KEY.into(), &2u32, &etag.unwrap()).unwrap()
}

/// The lock write fails, the sweep rolls the transaction back, and only then
/// does the spool deliver the lock.
#[tokio::test]
async fn a_lock_replayed_after_its_record_is_gone_is_freed() {
    let dir = tempfile::tempdir().unwrap();
    let (faulty, cipher) = Faulty::new(&dir.path().join("bucket"));
    let backend = SpooledBackend::new(faulty.clone(), dir.path().join("spool"));
    let op = update_op(&backend, &cipher).await;

    faulty.next(Op::Put, &lock_key(KEY), Fault::Fail);
    assert!(run_update(&backend, &cipher, vec![op.clone()]).await.is_err());
    tokio::time::sleep(Duration::from_millis(5)).await;
    let recovered = recover_stale_updates(&backend, &cipher, Duration::ZERO).await.unwrap();
    assert_eq!(recovered, 1);
    assert_eq!(backend.recover_pending().await.unwrap().resolved, 1);
    assert_eq!(list_all_keys(&backend, BOOKKEEPING).await.unwrap(), [lock_key(KEY)]);

    // It could still be a write in flight, until it is older than `max_age`.
    recover_stale_updates(&backend, &cipher, Duration::from_secs(60))
        .await
        .unwrap();
    assert!(!run_update(&backend, &cipher, vec![op.clone()]).await.unwrap().applied);

    tokio::time::sleep(Duration::from_millis(5)).await;
    let recovered = recover_stale_updates(&backend, &cipher, Duration::ZERO).await.unwrap();
    assert_eq!(recovered, 0, "there was no record to finish");
    assert!(run_update(&backend, &cipher, vec![op]).await.unwrap().applied);
    assert_eq!(get_json::<u32>(&backend, KEY, &cipher).await.unwrap().0, 2);
}

/// However old a lock is, a record means its transaction is still to be
/// resolved, and that is what releases it.
#[tokio::test]
async fn an_old_lock_with_a_young_record_is_kept() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let op = update_op(backend.as_ref(), &cipher).await;
    // Dies with its record committed and nothing applied.
    backend.next(Op::Put, KEY, Fault::Fail);
    assert!(run_update(backend.as_ref(), &cipher, vec![op]).await.is_err());

    let (_, etag) = backend.get(&lock_key(KEY)).await.unwrap();
    let records = list_all_keys(backend.as_ref(), BOOKKEEPING).await.unwrap();
    let record = records.iter().find(|key| !key.contains("/.locks/")).unwrap();
    let old = Lock {
        txn_id: record
            .trim_start_matches(BOOKKEEPING)
            .trim_end_matches(".json")
            .to_string(),
        acquired_at_ms: 1,
    };
    put_json(backend.as_ref(), &lock_key(KEY), &old, etag.as_deref(), &cipher)
        .await
        .unwrap();

    let age = Duration::from_secs(60);
    assert_eq!(recover_stale_updates(backend.as_ref(), &cipher, age).await.unwrap(), 0);
    assert!(backend.get(&lock_key(KEY)).await.unwrap().1.is_some());
}

/// Neither a lock that doesn't decrypt nor one naming an impossible
/// transaction keeps the rest from being freed.
#[tokio::test]
async fn a_broken_lock_does_not_stop_the_sweep() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let broken = lock_key("a");
    backend.put_cas(&broken, b"garbage".to_vec(), None).await.unwrap();
    for (key, txn_id) in [("b", "../../escape"), ("c", ""), ("d", "gone")] {
        let lock = Lock {
            txn_id: txn_id.to_string(),
            acquired_at_ms: 1,
        };
        put_json(backend.as_ref(), &lock_key(key), &lock, None, &cipher)
            .await
            .unwrap();
    }

    recover_stale_updates(backend.as_ref(), &cipher, Duration::from_secs(60))
        .await
        .unwrap();
    assert_eq!(list_all_keys(backend.as_ref(), BOOKKEEPING).await.unwrap(), [broken]);
}
