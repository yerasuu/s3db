//! What a tombstone says of itself where the store has no conditional delete: who is
//! removing it.

use crate::faulty::{Fault, Faulty, Op, Unconditional};
use crate::tombstone_races::{HOUR, USERS, back_up, deleted_by_v0_7_1, dies, keys, sweep_with, value, write};
use s3db::backup::{Destination, RestoreOptions, Source, restore_collection};
use s3db::{Backend, Cas, Cipher, DeleteOutcome, PurgeState};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

/// Creates and deletes 1, with its tombstone in either layout. Returns its key.
async fn deleted(backend: &dyn Backend, cipher: &Cipher, of_v0_7_1: bool) -> String {
    if of_v0_7_1 {
        deleted_by_v0_7_1(backend, cipher).await;
    } else {
        write(backend, cipher, 1).await;
        USERS.delete(backend, cipher, "a").await.unwrap();
    }
    keys(backend).await.remove(0)
}

async fn forget(backend: &Arc<Faulty>, cipher: &Cipher) -> anyhow::Result<bool> {
    USERS
        .forget_tombstone(&Unconditional(backend.clone()), cipher, "a")
        .await
}

/// Runs `call` until the fault that [`dies`] made is reached.
async fn until_it_dies(call: impl Future<Output = ()>, waiting: tokio::sync::oneshot::Receiver<()>) {
    tokio::select! {
        () = call => panic!("it was meant to die"),
        _ = waiting => {}
    }
}

#[tokio::test]
async fn only_one_of_two_calls_at_once_says_it_forgot_the_tombstone() {
    for of_v0_7_1 in [false, true] {
        // Where the first is when all of the other one happens.
        for at in [Op::Delete, Op::Put] {
            let dir = tempfile::tempdir().unwrap();
            let (backend, cipher) = Faulty::new(dir.path());
            let key = deleted(backend.as_ref(), &cipher, of_v0_7_1).await;
            let (other, other_cipher) = (backend.sibling(), cipher.clone());
            let (tell, told) = tokio::sync::oneshot::channel();
            let whole_call = async move { tell.send(forget(&other, &other_cipher).await.unwrap()).unwrap() };
            backend.next(at, &key, Fault::After(Box::pin(whole_call)));
            let ours = forget(&backend, &cipher).await.unwrap();
            assert!(!backend.has_faults());
            assert_ne!(ours, told.await.unwrap(), "{of_v0_7_1}, {at:?}");
            assert_eq!(ours, at == Op::Delete);
            assert!(keys(backend.as_ref()).await.is_empty());
        }
    }
}

#[tokio::test]
async fn only_one_of_two_sweeps_at_once_counts_what_it_removed() {
    for is_replaced in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = Faulty::new(dir.path());
        let b = backend.as_ref();
        let key = deleted(b, &cipher, is_replaced).await;
        if is_replaced {
            // A delete doesn't remove the one of v0.7.1.
            deleted(b, &cipher, false).await;
        }
        let purge_age = if is_replaced { HOUR } else { Duration::ZERO };
        let (other, other_cipher) = (backend.sibling(), cipher.clone());
        let first = async move {
            let store = Unconditional(other);
            let report = sweep_with(&store, &other_cipher, HOUR, purge_age).await;
            assert_eq!(report.tombstones_forgotten + report.tombstones_replaced, 0);
        };
        backend.next(Op::Delete, &key, Fault::After(Box::pin(first)));
        let report = sweep_with(&Unconditional(backend.clone()), &cipher, HOUR, purge_age).await;
        assert!(!backend.has_faults());
        let removed = (report.tombstones_forgotten, report.tombstones_replaced);
        assert_eq!(removed, if is_replaced { (0, 1) } else { (1, 0) });
        assert!(report.is_complete(), "{report:?}");
    }
}

/// It had said that it was removing the tombstone, and it is still there.
#[tokio::test]
async fn a_removal_that_died_is_finished_by_whatever_comes_next() {
    for of_v0_7_1 in [false, true] {
        for next in ["forget", "restore", "sweep", "delete"] {
            let dir = tempfile::tempdir().unwrap();
            let (backend, cipher) = Faulty::new(dir.path());
            let b = backend.as_ref();
            let key = deleted(b, &cipher, of_v0_7_1).await;
            let (stop, died) = dies();
            backend.next(Op::Delete, &key, stop);
            let call = async { drop(forget(&backend, &cipher).await) };
            until_it_dies(call, died).await;

            // It may have died, so it still counts.
            assert_eq!(USERS.list_tombstones(b, &cipher).await.unwrap().len(), 1);
            let store = Unconditional(backend.clone());
            match next {
                "forget" => assert!(!forget(&backend, &cipher).await.unwrap()),
                "restore" => USERS.restore::<u32>(&store, &cipher, "a").await.unwrap(),
                "sweep" => assert!(sweep_with(&store, &cipher, HOUR, Duration::ZERO).await.is_complete()),
                _ => {
                    let state = USERS.delete(&store, &cipher, "a").await.unwrap();
                    assert_eq!(state, PurgeState::Purged);
                    USERS.restore::<u32>(&store, &cipher, "a").await.unwrap();
                }
            }
            assert_eq!(keys(b).await, Vec::<String>::new(), "{of_v0_7_1}, {next}");
            let is_back = matches!(next, "restore" | "delete");
            assert_eq!(value(b, &cipher).await, is_back.then_some(1));
        }
    }
}

#[tokio::test]
async fn a_removal_whose_replies_are_lost_can_be_repeated() {
    for of_v0_7_1 in [false, true] {
        for at in 0..4 {
            let (op, fault, expected) = match at {
                0 => (Op::Put, Fault::LandThenConflict, Some(true)),
                1 => (Op::Put, Fault::LandThenFail, None),
                2 => (Op::Put, Fault::Fail, None),
                _ => (Op::Delete, Fault::Fail, None),
            };
            let dir = tempfile::tempdir().unwrap();
            let (backend, cipher) = Faulty::new(dir.path());
            let key = deleted(backend.as_ref(), &cipher, of_v0_7_1).await;
            backend.next(op, &key, fault);
            let answer = forget(&backend, &cipher).await;
            assert!(!backend.has_faults());
            assert_eq!(answer.ok(), expected, "{of_v0_7_1}, {at}");
            let _ = forget(&backend, &cipher).await.unwrap();
            assert!(keys(backend.as_ref()).await.is_empty());
        }
    }
}

#[tokio::test]
async fn a_backup_does_not_take_over_who_was_removing_a_tombstone() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let key = deleted(backend.as_ref(), &cipher, false).await;
    backend.next(Op::Delete, &key, Fault::Fail);
    assert!(forget(&backend, &cipher).await.is_err());
    back_up(backend.as_ref(), &cipher).await;

    let empty = tempfile::tempdir().unwrap();
    let (restored, _) = Faulty::new(empty.path());
    let from = Source::new(backend.as_ref(), &cipher);
    let to = Destination::new(restored.as_ref(), &cipher);
    restore_collection(from, to, &USERS, "one", RestoreOptions::default())
        .await
        .unwrap();
    assert!(forget(&restored, &cipher).await.unwrap());
}

/// Counts the writes that reach a store.
#[derive(Debug)]
struct Counting(Arc<dyn Backend>, AtomicUsize);

impl Counting {
    fn new(store: Arc<dyn Backend>) -> Self {
        Counting(store, AtomicUsize::new(0))
    }

    fn take(&self) -> usize {
        self.1.swap(0, Ordering::Relaxed)
    }
}

#[async_trait::async_trait]
impl Backend for Counting {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    async fn get(&self, key: &str) -> anyhow::Result<(Vec<u8>, Option<String>)> {
        self.0.get(key).await
    }
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> anyhow::Result<Cas> {
        self.1.fetch_add(1, Ordering::Relaxed);
        self.0.put_cas(key, body, expected_etag).await
    }
    async fn delete(&self, key: &str) -> anyhow::Result<DeleteOutcome> {
        self.0.delete(key).await
    }
    async fn delete_many(&self, keys: &[String]) -> anyhow::Result<DeleteOutcome> {
        self.0.delete_many(keys).await
    }
    async fn delete_cas(&self, key: &str, expected_etag: &str) -> anyhow::Result<Cas> {
        self.0.delete_cas(key, expected_etag).await
    }
    async fn list_prefix(&self, prefix: &str) -> anyhow::Result<Vec<(String, u64)>> {
        self.0.list_prefix(prefix).await
    }
    async fn get_range(&self, key: &str, offset: u64, len: u64) -> anyhow::Result<Vec<u8>> {
        self.0.get_range(key, offset, len).await
    }
}

/// The writes of a forget, and of a sweep that ages a tombstone out.
async fn writes_of_each(store: Counting, cipher: &Cipher, inner: &Faulty) -> [usize; 2] {
    deleted(inner, cipher, false).await;
    assert!(USERS.forget_tombstone(&store, cipher, "a").await.unwrap());
    let forget = store.take();
    deleted(inner, cipher, false).await;
    let report = sweep_with(&store, cipher, HOUR, Duration::ZERO).await;
    assert_eq!(report.tombstones_forgotten, 1);
    [forget, store.take()]
}

#[tokio::test]
async fn only_a_store_without_conditional_deletes_pays_for_the_marks() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let store = Counting::new(Arc::new(Unconditional(backend.clone())));
    assert_eq!(writes_of_each(store, &cipher, &backend).await, [1, 1]);

    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let store = Counting::new(backend.sibling());
    assert_eq!(writes_of_each(store, &cipher, &backend).await, [0, 0]);
    assert_eq!(value(backend.as_ref(), &cipher).await, None);
}
