//! What the layers above do when `RetryBackend` finds gone what it was deleting, and can't tell by whom.

use super::faulty::{Fault, Faulty, Op};
use s3db::ttl::{clear_expiry, expire_due, expiry_of, set_expiry};
use s3db::txn::{self, TxnOp};
use s3db::{
    Backend, Cas, Cipher, Collection, ExpiryConfig, PurgeState, RetryBackend, SecondaryIndex, Segment, ShardedIndex,
    UpdateOp, UpdateState, get_json, list_all_keys, put_json, run_update,
};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const NOTES: Collection = Collection::new("notes");
const ENTRY: &str = "notes/a.json";
const TOMBSTONES: &str = "notes/.deleted/*";

fn retrying(backend: &Arc<Faulty>) -> RetryBackend {
    RetryBackend::new(backend.clone(), 2, Duration::from_millis(1))
}

async fn create(backend: &dyn Backend, cipher: &Cipher) {
    assert_eq!(NOTES.put(backend, cipher, "a", &1, None).await.unwrap(), Cas::Ok);
}

fn at(seconds: u64) -> SystemTime {
    UNIX_EPOCH + Duration::from_secs(seconds)
}

/// Both said that it was them.
#[tokio::test]
async fn only_one_of_two_calls_says_that_it_forgot_a_tombstone() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    create(backend.as_ref(), &cipher).await;
    NOTES.delete(backend.as_ref(), &cipher, "a").await.unwrap();
    let (other, other_cipher) = (backend.sibling(), cipher.clone());
    let (tell, told) = tokio::sync::oneshot::channel();
    let forget = async move {
        let forgot = NOTES.forget_tombstone(other.as_ref(), &other_cipher, "a").await;
        tell.send(forgot.unwrap()).unwrap();
    };
    backend.next(Op::DeleteCas, TOMBSTONES, Fault::Fail);
    backend.next(Op::DeleteCas, TOMBSTONES, Fault::After(Box::pin(forget)));

    let ours = NOTES.forget_tombstone(&retrying(&backend), &cipher, "a").await.unwrap();

    assert!(told.await.unwrap());
    assert!(!ours);
}

#[tokio::test]
async fn an_entry_whose_delete_landed_is_deleted() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    create(backend.as_ref(), &cipher).await;
    backend.next(Op::DeleteCas, ENTRY, Fault::LandThenFail);

    let deleted = NOTES.delete(&retrying(&backend), &cipher, "a").await.unwrap();

    assert!(!backend.has_faults());
    assert_eq!(deleted, PurgeState::Purged);
    assert_eq!(backend.get(ENTRY).await.unwrap().1, None);
}

#[tokio::test]
async fn a_restore_goes_through_when_the_delete_of_the_tombstone_landed() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    create(backend.as_ref(), &cipher).await;
    NOTES.delete(backend.as_ref(), &cipher, "a").await.unwrap();
    backend.next(Op::DeleteCas, TOMBSTONES, Fault::LandThenFail);

    NOTES.restore::<u32>(&retrying(&backend), &cipher, "a").await.unwrap();

    assert!(!backend.has_faults());
    let (value, _) = NOTES.get::<u32>(backend.as_ref(), &cipher, "a").await.unwrap();
    assert_eq!(value, Some(1));
}

#[tokio::test]
async fn a_deadline_whose_delete_landed_is_cancelled() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    create(backend.as_ref(), &cipher).await;
    set_expiry(backend.as_ref(), &cipher, &NOTES, "a", at(1)).await.unwrap();
    backend.next(Op::DeleteCas, "notes/.expiry-at/*", Fault::LandThenFail);

    clear_expiry(&retrying(&backend), &cipher, &NOTES, "a").await.unwrap();

    assert!(!backend.has_faults());
    assert_eq!(expiry_of(backend.as_ref(), &cipher, &NOTES, "a").await.unwrap(), None);
    assert!(backend.get(ENTRY).await.unwrap().1.is_some());
}

#[tokio::test]
async fn an_entry_whose_delete_landed_has_expired() {
    for soft in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = Faulty::new(dir.path());
        create(backend.as_ref(), &cipher).await;
        set_expiry(backend.as_ref(), &cipher, &NOTES, "a", at(1)).await.unwrap();
        backend.next(Op::DeleteCas, ENTRY, Fault::LandThenFail);
        let mut config = ExpiryConfig::default();
        config.soft = soft;

        let report = expire_due(&retrying(&backend), &cipher, &NOTES, at(2), &config)
            .await
            .unwrap();

        assert!(!backend.has_faults());
        assert_eq!(report.expired, 1, "{soft}: {report:?}");
        assert!(report.is_complete(), "{soft}: {report:?}");
    }
}

/// An error there would leave the record to recovery, with everything written and the lock gone.
#[tokio::test]
async fn a_transaction_whose_lock_was_released_is_committed() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    assert_eq!(
        put_json(backend.as_ref(), "data/a.json", &1, None, &cipher)
            .await
            .unwrap(),
        Cas::Ok
    );
    let (_, etag) = get_json::<u32>(backend.as_ref(), "data/a.json", &cipher).await.unwrap();
    let op = UpdateOp::update("data/a.json".into(), &2, &etag.unwrap()).unwrap();
    backend.next(Op::DeleteCas, ".conf/txn-update/.locks/*", Fault::LandThenFail);

    let report = run_update(&retrying(&backend), &cipher, vec![op]).await.unwrap();

    assert!(!backend.has_faults());
    assert_ne!(report.state, UpdateState::Unfinished, "{report:?}");
    let left = list_all_keys(backend.as_ref(), ".conf/txn-update/").await.unwrap();
    assert!(left.is_empty(), "{left:?}");
}

#[tokio::test]
async fn a_transaction_that_took_back_its_writes_is_a_conflict() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    assert_eq!(
        put_json(backend.as_ref(), "data/b.json", &1, None, &cipher)
            .await
            .unwrap(),
        Cas::Ok
    );
    let ops = ["data/a.json", "data/b.json"].map(|key| TxnOp::create(key.into(), &2).unwrap());
    backend.next(Op::DeleteCas, "data/a.json", Fault::LandThenFail);

    let ran = txn::run(&retrying(&backend), &cipher, ops.into()).await.unwrap();

    assert!(!backend.has_faults());
    assert_eq!(ran, Cas::Conflict);
    let keys = list_all_keys(backend.as_ref(), "").await.unwrap();
    assert_eq!(keys, ["data/b.json"]);
}

#[tokio::test]
async fn a_claim_whose_delete_landed_is_released() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let index = SecondaryIndex::new("idx", "email", Segment::Raw);
    assert!(index.claim_once(backend.as_ref(), &cipher, "a", &1).await.unwrap());
    backend.next(Op::DeleteCas, "idx/*", Fault::LandThenFail);

    let released = index.release_if_held_by(&retrying(&backend), &cipher, "a", &1).await;

    assert!(!backend.has_faults());
    assert!(released.unwrap());
}

/// The delete of the old key of each claim that changes of shard.
#[tokio::test]
async fn a_rebalance_goes_on_past_deletes_that_landed() {
    const NAMES: [&str; 4] = ["a", "b", "c", "d"];
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let index = ShardedIndex::new("idx", "name", Segment::Raw);
    for name in NAMES {
        assert!(index.claim_once(backend.as_ref(), &cipher, name, &1).await.unwrap());
    }
    index.begin_rebalance(backend.as_ref(), &cipher).await.unwrap();
    for name in ["b", "d"] {
        backend.next(Op::DeleteCas, &format!("idx/name/0/{name}.json"), Fault::LandThenFail);
    }

    index.complete_rebalance(&retrying(&backend), &cipher).await.unwrap();

    assert!(!backend.has_faults());
    for name in NAMES {
        let (held, _) = index.resolve::<u32>(backend.as_ref(), &cipher, name).await.unwrap();
        assert_eq!(held, Some(1), "{name}");
        index.release(backend.as_ref(), &cipher, name).await.unwrap();
        assert!(index.claim_once(backend.as_ref(), &cipher, name, &2).await.unwrap());
    }
}

/// What the review of the changes since #845 found (#900): a conflict says that nothing was done, and here the version
/// that the delete named is gone by it. That the key has something doesn't tell: another process created it since, with a
/// write that only goes through where there is nothing.
#[tokio::test]
#[ignore = "#900: a retried delete that landed is answered as a conflict if the key was created again meanwhile"]
async fn a_delete_that_landed_is_not_a_conflict_because_the_key_was_created_again() {
    const KEY: &str = "raw/k.json";
    let dir = tempfile::tempdir().unwrap();
    let (backend, _) = Faulty::new(dir.path());
    assert_eq!(backend.put_cas(KEY, b"one".to_vec(), None).await.unwrap(), Cas::Ok);
    let etag = backend.get(KEY).await.unwrap().1.unwrap();
    let other = backend.sibling();
    let create_again = async move {
        assert_eq!(other.put_cas(KEY, b"two".to_vec(), None).await.unwrap(), Cas::Ok);
    };
    backend.next(Op::DeleteCas, KEY, Fault::LandThenFail);
    backend.next(Op::DeleteCas, KEY, Fault::After(Box::pin(create_again)));

    let deleted = retrying(&backend).delete_cas(KEY, &etag).await;

    assert!(!backend.has_faults());
    assert!(
        !matches!(deleted, Ok(Cas::Conflict)),
        "it deleted the version that it named, and says that nothing was done"
    );
}

/// The same from above: the entry was deleted by this call, and created again by somebody who found nothing there. The
/// call takes the conflict for a lost race and deletes what it finds, which is the new entry.
#[tokio::test]
#[ignore = "#900: one delete of an entry also takes the entry that was created after it had landed"]
async fn a_delete_that_landed_leaves_the_entry_that_was_created_after_it() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    create(backend.as_ref(), &cipher).await;
    let (other, other_cipher) = (backend.sibling(), cipher.clone());
    let create_again = async move {
        let created = NOTES.put(other.as_ref(), &other_cipher, "a", &2, None).await;
        assert_eq!(created.unwrap(), Cas::Ok);
    };
    backend.next(Op::DeleteCas, ENTRY, Fault::LandThenFail);
    backend.next(Op::DeleteCas, ENTRY, Fault::After(Box::pin(create_again)));

    let deleted = NOTES.delete(&retrying(&backend), &cipher, "a").await;

    assert!(!backend.has_faults(), "{deleted:?}");
    let (found, _) = NOTES.get::<i32>(backend.as_ref(), &cipher, "a").await.unwrap();
    assert_eq!(found, Some(2), "{deleted:?}");
}

/// A3 of `docs/s3db-slot-arbitration.md`, which the ballots have rule R for, under `RetryBackend` on any driver: the first
/// attempt to create the key lands, somebody else deletes what it created, and the second attempt finds the key as it
/// expected it and creates it once more. The delete was confirmed, and what it deleted is back.
#[tokio::test]
#[ignore = "#903: waits for the owner, entries are in write_in_doubt: a retried creation whose first attempt landed brings back what somebody else deleted since"]
async fn a_creation_that_landed_and_was_deleted_is_not_carried_out_again() {
    const KEY: &str = "raw/k.json";
    let dir = tempfile::tempdir().unwrap();
    let (backend, _) = Faulty::new(dir.path());
    let other = backend.sibling();
    let delete = async move {
        let (body, etag) = other.get(KEY).await.unwrap();
        assert_eq!(body, b"one");
        assert_eq!(other.delete_cas(KEY, &etag.unwrap()).await.unwrap(), Cas::Ok);
    };
    backend.next(Op::Put, KEY, Fault::LandThenFail);
    backend.next(Op::Put, KEY, Fault::After(Box::pin(delete)));

    let created = retrying(&backend).put_cas(KEY, b"one".to_vec(), None).await;

    assert!(!backend.has_faults());
    let left = backend.get(KEY).await.unwrap().1;
    assert_eq!(
        left, None,
        "{created:?}: it was created twice, over the delete of somebody else"
    );
}
