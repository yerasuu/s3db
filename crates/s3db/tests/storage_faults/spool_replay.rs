//! What a spool replays of a transaction whose caller got an error.

use crate::faulty::{Fault, Faulty, Op};
use s3db::txn::{self, TxnOp};
use s3db::{
    Backend, CachedBackend, Cas, Cipher, RequestCache, SpooledBackend, UpdateOp, get_json, list_all_keys, put_json,
    recover_stale_updates, run_update,
};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

const KEY: &str = "data/a.json";
const KEY_B: &str = "data/b.json";
/// `data/a.json` in unpadded URL-safe base64, as `run_update` names its lock.
const LOCK: &str = ".conf/txn-update/.locks/ZGF0YS9hLmpzb24.json";

struct Setup {
    faulty: Arc<Faulty>,
    spool: Arc<SpooledBackend>,
    /// The caches a server puts over the spool, which must not hide from it
    /// that a write belongs to a transaction.
    backend: RequestCache,
    cipher: Arc<Cipher>,
}

fn setup(root: &Path) -> Setup {
    let (faulty, cipher) = Faulty::new(&root.join("bucket"));
    let spool = Arc::new(SpooledBackend::new(faulty.clone(), root.join("spool")));
    let backend = RequestCache::new(Arc::new(CachedBackend::new(spool.clone(), Default::default())));
    Setup {
        faulty,
        spool,
        backend,
        cipher,
    }
}

fn batch() -> Vec<TxnOp> {
    vec![
        TxnOp::create(KEY.into(), &1u32).unwrap(),
        TxnOp::create(KEY_B.into(), &2u32).unwrap(),
    ]
}

async fn assert_nothing_left(s: &Setup) {
    assert_eq!(s.spool.recover_pending().await.unwrap().resolved, 0);
    assert_eq!(
        list_all_keys(s.faulty.as_ref(), "").await.unwrap(),
        Vec::<String>::new()
    );
}

#[tokio::test]
async fn a_rolled_back_batch_does_not_come_back() {
    for failing in [KEY, KEY_B] {
        let dir = tempfile::tempdir().unwrap();
        let s = setup(dir.path());
        s.faulty.next(Op::Put, failing, Fault::Fail);
        assert!(txn::run(&s.backend, &s.cipher, batch()).await.is_err());
        tokio::time::sleep(Duration::from_millis(5)).await;
        assert_eq!(
            txn::recover_stale(&s.backend, &s.cipher, Duration::ZERO).await.unwrap(),
            1
        );
        // The second look is what removes the record.
        tokio::time::sleep(Duration::from_millis(5)).await;
        txn::recover_stale(&s.backend, &s.cipher, Duration::ZERO).await.unwrap();

        assert_nothing_left(&s).await;
    }
}

#[tokio::test]
async fn the_lock_of_a_rolled_back_update_does_not_come_back() {
    let dir = tempfile::tempdir().unwrap();
    let s = setup(dir.path());
    let op = UpdateOp::create(KEY.into(), &1u32).unwrap();
    s.faulty.next(Op::Put, LOCK, Fault::Fail);
    assert!(run_update(&s.backend, &s.cipher, vec![op.clone()]).await.is_err());
    tokio::time::sleep(Duration::from_millis(5)).await;
    let recovered = recover_stale_updates(&s.backend, &s.cipher, Duration::ZERO).await;
    assert_eq!(recovered.unwrap(), 1);

    assert_nothing_left(&s).await;
    assert!(run_update(&s.backend, &s.cipher, vec![op]).await.unwrap().applied);
}

/// Without an intent to compare with, a lost reply still has to be told from a
/// write that failed.
#[tokio::test]
async fn a_batch_whose_reply_was_lost_commits() {
    let dir = tempfile::tempdir().unwrap();
    let s = setup(dir.path());
    s.faulty.next(Op::Put, KEY, Fault::LandThenFail);

    assert_eq!(txn::run(&s.backend, &s.cipher, batch()).await.unwrap(), Cas::Ok);
    assert_eq!(get_json::<u32>(&s.backend, KEY, &s.cipher).await.unwrap().0, 1);
}

/// Writes that no record recovers, before and after a transaction in the same
/// task, are still owed.
#[tokio::test]
async fn other_writes_are_still_replayed() {
    let dir = tempfile::tempdir().unwrap();
    let s = setup(dir.path());
    assert_eq!(txn::run(&s.backend, &s.cipher, batch()).await.unwrap(), Cas::Ok);
    s.faulty.next(Op::Put, "plain", Fault::Fail);
    assert!(put_json(&s.backend, "plain", &3u32, None, &s.cipher).await.is_err());

    assert_eq!(s.spool.recover_pending().await.unwrap().resolved, 1);
    let backend: &dyn Backend = s.faulty.as_ref();
    assert_eq!(get_json::<u32>(backend, "plain", &s.cipher).await.unwrap().0, 3);
}
