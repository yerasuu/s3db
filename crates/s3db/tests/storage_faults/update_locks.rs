use crate::faulty::{Fault, Faulty, Op};
use base64::Engine;
use s3db::{
    Backend, Cas, Cipher, UpdateOp, UpdateState, get_json, list_all_keys, put_json, recover_stale_updates, run_update,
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
    assert_eq!(put_json(backend, KEY, &1u32, None, cipher).await.unwrap(), Cas::Ok);
    let (_, etag) = get_json::<u32>(backend, KEY, cipher).await.unwrap();
    UpdateOp::update(KEY.into(), &2u32, &etag.unwrap()).unwrap()
}

fn now_ms() -> u64 {
    let since = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
    since.unwrap().as_millis() as u64
}

/// The request that took the lock reports an error, and only gets to the
/// storage once the sweep has rolled the transaction back.
#[tokio::test]
async fn a_lock_landing_after_its_record_is_gone_is_freed() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let backend = backend.as_ref();
    let op = update_op(backend, &cipher).await;
    let late = Lock {
        txn_id: "gone".to_string(),
        acquired_at_ms: now_ms(),
    };
    assert_eq!(
        put_json(backend, &lock_key(KEY), &late, None, &cipher).await.unwrap(),
        Cas::Ok
    );

    // It could still belong to a running call, until it is older than `max_age`.
    recover_stale_updates(backend, &cipher, Duration::from_secs(60))
        .await
        .unwrap();
    assert!(
        !run_update(backend, &cipher, vec![op.clone()])
            .await
            .unwrap()
            .is_committed()
    );

    tokio::time::sleep(Duration::from_millis(5)).await;
    let recovered = recover_stale_updates(backend, &cipher, Duration::ZERO).await.unwrap();
    assert_eq!(recovered.recovered, 0, "there was no record to finish");
    assert!(run_update(backend, &cipher, vec![op]).await.unwrap().is_committed());
    assert_eq!(get_json::<u32>(backend, KEY, &cipher).await.unwrap().0, 2);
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
    let report = run_update(backend.as_ref(), &cipher, vec![op]).await.unwrap();
    assert_eq!(report.state, UpdateState::Unfinished);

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
    assert_eq!(
        put_json(backend.as_ref(), &lock_key(KEY), &old, etag.as_deref(), &cipher)
            .await
            .unwrap(),
        Cas::Ok
    );

    let age = Duration::from_secs(60);
    let young = recover_stale_updates(backend.as_ref(), &cipher, age).await.unwrap();
    assert_eq!(young.recovered, 0);
    assert!(backend.get(&lock_key(KEY)).await.unwrap().1.is_some());
}

/// Neither a lock that doesn't decrypt nor one naming an impossible
/// transaction keeps the rest from being freed.
#[tokio::test]
async fn a_broken_lock_does_not_stop_the_sweep() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let broken = lock_key("a");
    assert_eq!(
        backend.put_cas(&broken, b"garbage".to_vec(), None).await.unwrap(),
        Cas::Ok
    );
    for (key, txn_id) in [("b", "../../escape"), ("c", ""), ("d", "gone")] {
        let lock = Lock {
            txn_id: txn_id.to_string(),
            acquired_at_ms: 1,
        };
        assert_eq!(
            put_json(backend.as_ref(), &lock_key(key), &lock, None, &cipher)
                .await
                .unwrap(),
            Cas::Ok
        );
    }

    recover_stale_updates(backend.as_ref(), &cipher, Duration::from_secs(60))
        .await
        .unwrap();
    assert_eq!(list_all_keys(backend.as_ref(), BOOKKEEPING).await.unwrap(), [broken]);
}

/// A write that fails during the sweep keeps its key locked, whatever becomes
/// of the others: its value is still owed.
#[tokio::test]
async fn a_write_failing_in_the_sweep_leaves_only_its_own_key_locked() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let backend = backend.as_ref();
    let others = ["data/0.json", "data/b.json"];
    let mut ops = vec![update_op(backend, &cipher).await];
    ops.extend(others.map(|key| UpdateOp::create(key.into(), &2u32).unwrap()));
    // Dies with its record committed and nothing applied.
    backend.next(Op::Put, others[0], Fault::Fail);
    let report = run_update(backend, &cipher, ops).await.unwrap();
    assert_eq!(report.state, UpdateState::Unfinished);

    tokio::time::sleep(Duration::from_millis(5)).await;
    backend.next(Op::Put, KEY, Fault::Fail);
    assert!(recover_stale_updates(backend, &cipher, Duration::ZERO).await.is_err());
    assert_eq!(get_json::<u32>(backend, KEY, &cipher).await.unwrap().0, 1);
    assert!(backend.get(&lock_key(KEY)).await.unwrap().1.is_some());
    for key in others {
        assert_eq!(get_json::<u32>(backend, key, &cipher).await.unwrap().0, 2, "{key}");
        assert!(backend.get(&lock_key(key)).await.unwrap().1.is_none(), "{key}");
        backend.delete(key).await.unwrap().ensure_complete().unwrap();
    }

    assert_eq!(
        recover_stale_updates(backend, &cipher, Duration::ZERO)
            .await
            .unwrap()
            .recovered,
        1
    );
    assert_eq!(list_all_keys(backend, "").await.unwrap(), [KEY]);
    assert_eq!(get_json::<u32>(backend, KEY, &cipher).await.unwrap().0, 2);
}

/// Past the commit point an error would read as "nothing happened".
#[tokio::test]
async fn a_write_failing_after_the_commit_is_reported_as_unfinished() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let op = update_op(backend.as_ref(), &cipher).await;
    backend.next(Op::Put, KEY, Fault::Fail);

    let report = run_update(backend.as_ref(), &cipher, vec![op]).await.unwrap();
    assert_eq!(report.state, UpdateState::Unfinished);
    assert!(report.is_committed());

    recover_stale_updates(backend.as_ref(), &cipher, Duration::ZERO)
        .await
        .unwrap();
    assert_eq!(get_json::<u32>(backend.as_ref(), KEY, &cipher).await.unwrap().0, 2);
}

/// The commit point can be written and its reply lost.
#[tokio::test]
async fn a_commit_whose_reply_is_lost_is_not_an_error() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let op = update_op(backend.as_ref(), &cipher).await;
    // The record's name is only known once it is written, before the locks.
    let inner = backend.clone();
    backend.next(
        Op::Put,
        &lock_key(KEY),
        Fault::After(Box::pin(async move {
            let records = list_all_keys(inner.as_ref(), BOOKKEEPING).await.unwrap();
            inner.next(Op::Put, &records[0], Fault::LandThenFail);
        })),
    );

    let report = run_update(backend.as_ref(), &cipher, vec![op]).await.unwrap();
    assert_eq!(report.state, UpdateState::Unfinished);
    assert!(!backend.has_faults());

    recover_stale_updates(backend.as_ref(), &cipher, Duration::ZERO)
        .await
        .unwrap();
    assert_eq!(get_json::<u32>(backend.as_ref(), KEY, &cipher).await.unwrap().0, 2);
}
