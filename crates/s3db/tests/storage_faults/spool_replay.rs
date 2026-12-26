//! What a spool replays of a write or a transaction whose caller got an error.

use crate::faulty::{Fault, Faulty, Op};
use s3db::txn::{self, TxnOp};
use s3db::{
    Backend, CachedBackend, Cas, Cipher, NoopMetrics, RecoveryReport, RequestCache, ResilienceConfig, ResilientBackend,
    SpooledBackend, UpdateOp, build_resilient_backend, get_json, list_all_keys, put_json, recover_stale_updates,
    run_update,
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
    assert!(
        run_update(&s.backend, &s.cipher, vec![op])
            .await
            .unwrap()
            .is_committed()
    );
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

/// The stack a server runs, with one retry.
fn resilient(faulty: &Arc<Faulty>, root: &Path) -> ResilientBackend {
    let config = {
        let mut built = ResilienceConfig::default();
        built.local_dir = root.to_path_buf();
        built.max_retries = 1;
        built.base_backoff = Duration::from_millis(1);
        built
    };
    build_resilient_backend(faulty.clone(), config, Arc::new(NoopMetrics))
}

/// The next write of `KEY` lands without a reply, its retry conflicts with it,
/// and every read that would tell whose value is there fails.
fn land_unconfirmed(faulty: &Faulty, failed_reads: usize) {
    faulty.next(Op::Put, KEY, Fault::LandThenFail);
    for _ in 0..failed_reads {
        faulty.next(Op::Get, KEY, Fault::Fail);
    }
}

/// The conflict proves that the key existed, so nothing is owed, and replaying
/// the creation would undo a deletion made since.
#[tokio::test]
async fn a_create_answered_with_an_unexplained_conflict_does_not_come_back() {
    let dir = tempfile::tempdir().unwrap();
    let (faulty, _) = Faulty::new(&dir.path().join("bucket"));
    let stack = resilient(&faulty, dir.path());
    // The retrying layer's and the spool's, each tried twice.
    land_unconfirmed(&faulty, 4);
    assert!(stack.backend.put_cas(KEY, b"v".to_vec(), None).await.is_err());
    assert!(!faulty.has_faults());
    let other = faulty.sibling();
    assert!(other.get(KEY).await.unwrap().1.is_some());
    other.delete(KEY).await.unwrap().ensure_complete().unwrap();

    let report = stack.spool.unwrap().recover_pending().await.unwrap();

    assert_eq!(other.get(KEY).await.unwrap().1, None);
    assert_eq!(report, RecoveryReport::default());
}

#[tokio::test]
async fn a_replayed_create_answered_with_an_unexplained_conflict_is_not_replayed_again() {
    let dir = tempfile::tempdir().unwrap();
    let (faulty, _) = Faulty::new(&dir.path().join("bucket"));
    let stack = resilient(&faulty, dir.path());
    let spool = stack.spool.unwrap();
    faulty.next(Op::Put, KEY, Fault::Fail);
    faulty.next(Op::Put, KEY, Fault::Fail);
    assert!(stack.backend.put_cas(KEY, b"v".to_vec(), None).await.is_err());
    // The sweep looks at the key before it writes.
    faulty.next(Op::Get, KEY, Fault::After(Box::pin(async {})));
    land_unconfirmed(&faulty, 2);
    let first = spool.recover_pending().await.unwrap();
    assert!(!faulty.has_faults());
    let other = faulty.sibling();
    other.delete(KEY).await.unwrap().ensure_complete().unwrap();

    let second = spool.recover_pending().await.unwrap();

    assert_eq!(other.get(KEY).await.unwrap().1, None);
    assert_eq!((first.resolved, first.still_pending), (1, 0));
    assert_eq!(second, RecoveryReport::default());
}

/// Neither is dropped: a create the store never answered may still be owed, and
/// an update is safe to replay.
#[tokio::test]
async fn other_unconfirmed_writes_stay_queued() {
    let dir = tempfile::tempdir().unwrap();
    let (faulty, _) = Faulty::new(&dir.path().join("bucket"));
    let stack = resilient(&faulty, dir.path());
    let spool = stack.spool.unwrap();
    let mut resolved = RecoveryReport::default();
    resolved.resolved = 1;
    for _ in 0..2 {
        faulty.next(Op::Put, KEY, Fault::Fail);
        faulty.next(Op::Get, KEY, Fault::Fail);
    }
    assert!(stack.backend.put_cas(KEY, b"v1".to_vec(), None).await.is_err());
    assert_eq!(spool.recover_pending().await.unwrap(), resolved);
    let (stored, etag) = faulty.get(KEY).await.unwrap();
    assert_eq!(stored, b"v1");

    land_unconfirmed(&faulty, 4);
    let update = stack.backend.put_cas(KEY, b"v2".to_vec(), etag.as_deref()).await;
    assert!(update.is_err());
    assert!(!faulty.has_faults());
    assert_eq!(spool.recover_pending().await.unwrap(), resolved);
    assert_eq!(faulty.get(KEY).await.unwrap().0, b"v2");
}
