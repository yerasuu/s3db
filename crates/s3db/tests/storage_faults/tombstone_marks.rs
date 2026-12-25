//! What a tombstone says of itself: where the store has no conditional delete, who is
//! removing it, and on any store, that it is a copy nobody has checked yet.

use crate::faulty::{Fault, Faulty, Op, Unconditional};
use crate::tombstone_forgets::store;
use crate::tombstone_races::{
    ENTRY, HOUR, OWN, SHARED, UNDOING, USERS, back_up, backed_up_and_deleted, deleted_by_v0_7_1, dies, keys,
    move_tombstones, record, sweep_with, undo, value, write,
};
use s3db::backup::{Destination, RestoreOptions, Source, restore_collection};
use s3db::compat::{ApplyOptions, CheckOptions, Issue, Step, apply, check};
use s3db::{Backend, Cas, Cipher, DeleteOutcome, PurgeState, put_json};
use serde_json::Value;
use std::path::Path;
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
    let store = store(backend.clone(), false);
    USERS.forget_tombstone(store.as_ref(), cipher, "a").await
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

/// Stops a move once its copy is stored and the delete undone.
async fn move_that_dies(
    root: &Path,
    how: &'static str,
    (conditional, owed): (bool, bool),
) -> (Arc<Faulty>, Arc<Cipher>) {
    let (backend, cipher) = Faulty::new(root);
    let b = backend.as_ref();
    backed_up_and_deleted(b, &cipher).await;
    if owed {
        let mut record = record(b, &cipher, SHARED).await;
        record["purge_state"] = Value::from("Pending");
        let (_, etag) = b.get(SHARED).await.unwrap();
        let stored = put_json(b, SHARED, &record, etag.as_deref(), &cipher).await.unwrap();
        assert_eq!(stored, Cas::Ok);
    }
    let (stop, died) = dies();
    let (faulty, other, other_cipher) = (backend.clone(), backend.sibling(), cipher.clone());
    let meanwhile = async move {
        undo(how, other.as_ref(), &other_cipher).await;
        faulty.next(Op::Get, SHARED, stop);
    };
    backend.next(Op::Put, OWN, Fault::After(Box::pin(meanwhile)));
    let store = store(backend.clone(), conditional);
    until_it_dies(move_tombstones(store.as_ref(), &cipher), died).await;
    assert_eq!(keys(b).await.len(), 1);
    (backend, cipher)
}

#[tokio::test]
async fn an_undone_delete_is_not_listed_when_the_move_of_its_tombstone_dies() {
    for conditional in [true, false] {
        for how in UNDOING {
            let dir = tempfile::tempdir().unwrap();
            let (backend, cipher) = move_that_dies(dir.path(), how, (conditional, false)).await;
            let store = store(backend, conditional);
            let store = store.as_ref();
            let listed = USERS.list_tombstones(store, &cipher).await.unwrap();
            assert_eq!(listed, [], "{conditional}, {how}");
            assert!(USERS.restore::<u32>(store, &cipher, "a").await.is_err());
            assert!(!USERS.forget_tombstone(store, &cipher, "a").await.unwrap());

            let report = sweep_with(store, &cipher, HOUR, HOUR).await;
            assert!(report.is_complete(), "{report:?}");
            assert!(keys(store).await.is_empty());
            let is_back = how != "forget";
            assert_eq!(value(store, &cipher).await, is_back.then_some(1));
        }
    }
}

/// The copy says that the delete is owed, and it no longer is.
#[tokio::test]
async fn nothing_deletes_a_restored_entry_for_the_copy_of_a_move_that_died() {
    for conditional in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = move_that_dies(dir.path(), "restore", (conditional, true)).await;
        let b = backend.as_ref();
        let report = check(b, Some(&cipher), &CheckOptions::default()).await.unwrap();
        assert_eq!(report.of(Issue::PendingDeletes).count(), 0, "{report:?}");
        let _ = USERS.retry_pending_purge(b, &cipher, "a").await.unwrap();
        assert_eq!(USERS.list_tombstones(b, &cipher).await.unwrap(), []);
        let report = sweep_with(b, &cipher, Duration::ZERO, HOUR).await;
        assert_eq!(report.tombstones_retried, 0);
        assert!(keys(b).await.is_empty());
        assert_eq!(value(b, &cipher).await, Some(1));
    }
}

/// Of the sweep itself, between saying that it removes the copy and doing it.
#[tokio::test]
async fn a_sweep_that_fails_to_remove_an_abandoned_copy_is_repeated() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = move_that_dies(dir.path(), "restore", (false, false)).await;
    let store = Unconditional(backend.clone());
    backend.next(Op::Delete, OWN, Fault::Fail);
    let report = sweep_with(&store, &cipher, HOUR, HOUR).await;
    assert_eq!(report.tombstones_forget_failed, 1);
    assert_eq!(USERS.list_tombstones(&store, &cipher).await.unwrap(), []);
    assert!(sweep_with(&store, &cipher, HOUR, HOUR).await.is_complete());
    assert!(keys(&store).await.is_empty());
}

/// The requests of a move once it has stored its copy, in order.
fn steps(conditional: bool) -> &'static [&'static str] {
    if conditional {
        &["look", "confirm", "delete"]
    } else {
        &["mark", "confirm", "delete"]
    }
}

/// Applies `fault` to that request of the next move, or to the one that stores its copy.
fn next_step(backend: &Arc<Faulty>, conditional: bool, step: &str, fault: Fault) {
    let (op, key) = match step {
        "copy" => return backend.next(Op::Put, OWN, fault),
        "look" => (Op::Get, SHARED),
        "mark" => (Op::Put, SHARED),
        "confirm" => (Op::Put, OWN),
        _ if conditional => (Op::DeleteCas, SHARED),
        _ => (Op::Delete, SHARED),
    };
    let faulty = backend.clone();
    let arm = async move { faulty.next(op, key, fault) };
    backend.next(Op::Put, OWN, Fault::After(Box::pin(arm)));
}

/// With nobody else around.
#[tokio::test]
async fn a_move_that_dies_anywhere_leaves_the_delete_as_it_was() {
    for conditional in [true, false] {
        for at in steps(conditional) {
            for next in ["move", "restore", "forget", "sweep"] {
                let case = format!("{conditional}, {at}, {next}");
                let dir = tempfile::tempdir().unwrap();
                let (backend, cipher) = Faulty::new(dir.path());
                let b = backend.as_ref();
                deleted(b, &cipher, true).await;
                let (stop, died) = dies();
                next_step(&backend, conditional, at, stop);
                let store = store(backend.clone(), conditional);
                let store = store.as_ref();
                until_it_dies(move_tombstones(store, &cipher), died).await;
                assert_eq!(keys(b).await.len(), 2, "{case}");
                assert_eq!(USERS.list_tombstones(b, &cipher).await.unwrap().len(), 1, "{case}");

                match next {
                    "move" => move_tombstones(store, &cipher).await,
                    // Both are of this delete, and only one of them is to go for that.
                    "sweep" => assert!(sweep_with(store, &cipher, HOUR, HOUR).await.is_complete()),
                    "forget" => assert!(USERS.forget_tombstone(store, &cipher, "a").await.unwrap(), "{case}"),
                    _ => {}
                }
                if next == "forget" {
                    assert!(USERS.restore::<u32>(store, &cipher, "a").await.is_err());
                } else {
                    if next == "move" {
                        let moved = keys(b).await;
                        assert!(moved.len() == 1 && moved[0] != SHARED, "{case}: {moved:?}");
                        let record = record(b, &cipher, &moved[0]).await;
                        for mark in ["is_provisional", "removed_by"] {
                            assert!(record.get(mark).is_none(), "{case}: {record}");
                        }
                    }
                    USERS.restore::<u32>(store, &cipher, "a").await.unwrap();
                    assert_eq!(value(b, &cipher).await, Some(1));
                }
                assert_eq!(keys(b).await, Vec::<String>::new(), "{case}");
            }
        }
    }
}

#[tokio::test]
async fn two_moves_at_once_keep_the_tombstone_at_every_step() {
    for conditional in [true, false] {
        for at in ["copy"].iter().chain(steps(conditional)) {
            let dir = tempfile::tempdir().unwrap();
            let (backend, cipher) = Faulty::new(dir.path());
            deleted(backend.as_ref(), &cipher, true).await;
            let (other, other_cipher) = (store(backend.sibling(), conditional), cipher.clone());
            let whole_move = async move { move_tombstones(other.as_ref(), &other_cipher).await };
            next_step(&backend, conditional, at, Fault::After(Box::pin(whole_move)));
            let store = store(backend.clone(), conditional);
            let store = store.as_ref();
            move_tombstones(store, &cipher).await;
            assert!(!backend.has_faults());
            assert_eq!(keys(store).await.len(), 1, "{conditional}, {at}");
            assert_eq!(USERS.list_tombstones(store, &cipher).await.unwrap().len(), 1);
            USERS.restore::<u32>(store, &cipher, "a").await.unwrap();
            assert_eq!(value(store, &cipher).await, Some(1));
            assert!(keys(store).await.is_empty());
        }
    }
}

/// All of a restore or a forget, right before the copy is confirmed.
#[tokio::test]
async fn a_delete_undone_before_its_copy_is_confirmed_leaves_none() {
    for conditional in [true, false] {
        for how in ["restore", "forget"] {
            let dir = tempfile::tempdir().unwrap();
            let (backend, cipher) = Faulty::new(dir.path());
            deleted(backend.as_ref(), &cipher, true).await;
            let (other, other_cipher) = (store(backend.sibling(), conditional), cipher.clone());
            let whole_call = async move { undo(how, other.as_ref(), &other_cipher).await };
            next_step(&backend, conditional, "confirm", Fault::After(Box::pin(whole_call)));
            move_tombstones(store(backend.clone(), conditional).as_ref(), &cipher).await;
            assert!(!backend.has_faults());
            assert!(keys(backend.as_ref()).await.is_empty(), "{conditional}, {how}");
        }
    }
}

/// The store has got conditional deletes since the move died, or is another one now.
#[tokio::test]
async fn a_move_with_conditional_deletes_finishes_one_without() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let b = backend.as_ref();
    deleted(b, &cipher, true).await;
    let (stop, died) = dies();
    let faulty = backend.clone();
    let arm = async move { faulty.next(Op::Get, SHARED, stop) };
    backend.next(Op::Put, OWN, Fault::After(Box::pin(arm)));
    let store = Unconditional(backend.clone());
    until_it_dies(move_tombstones(&store, &cipher), died).await;

    move_tombstones(b, &cipher).await;
    assert_eq!(keys(b).await.len(), 1);
    USERS.restore::<u32>(b, &cipher, "a").await.unwrap();
    assert_eq!(value(b, &cipher).await, Some(1));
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

/// The writes of a forget, a sweep that ages a tombstone out, and a move.
async fn writes_of_each(store: Counting, cipher: &Cipher, inner: &Faulty) -> [usize; 3] {
    deleted(inner, cipher, false).await;
    assert!(USERS.forget_tombstone(&store, cipher, "a").await.unwrap());
    let forget = store.take();
    deleted(inner, cipher, false).await;
    let report = sweep_with(&store, cipher, HOUR, Duration::ZERO).await;
    assert_eq!(report.tombstones_forgotten, 1);
    let sweep = store.take();
    deleted(inner, cipher, true).await;
    let options = ApplyOptions::default().with_steps([Step::MoveTombstones]);
    assert!(apply(&store, cipher, &options).await.unwrap().is_complete());
    [forget, sweep, store.take()]
}

#[tokio::test]
async fn the_marks_cost_no_more_writes_than_these() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let store = Counting::new(Arc::new(Unconditional(backend.clone())));
    assert_eq!(writes_of_each(store, &cipher, &backend).await, [1, 1, 3]);

    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let store = Counting::new(backend.sibling());
    assert_eq!(writes_of_each(store, &cipher, &backend).await, [0, 0, 2]);
    assert_eq!(value(backend.as_ref(), &cipher).await, None);
    assert!(backend.get(ENTRY).await.unwrap().1.is_none());
}
