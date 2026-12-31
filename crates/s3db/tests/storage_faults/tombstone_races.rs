//! Tombstones that two calls are at, or that a call left behind when it died.

use crate::faulty::{Fault, Faulty, Marking, Op, Unconditional};
use futures::future::BoxFuture;
use s3db::backup::{
    BackupOptions, Destination, OnExisting, RestoreOptions, Source, backup_collection, restore_collection,
};
use s3db::compat::{ApplyOptions, Step, StepOutcome, apply};
use s3db::gc::sweep;
use s3db::{Backend, Cas, Cipher, Collection, GcConfig, GcReport, get_json, put_json};
use serde_json::Value;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::oneshot;

pub const USERS: Collection = Collection::new("users");
pub const ENTRY: &str = "users/a.json";
pub const OWN: &str = "users/.deleted/.by-hash/*";
pub const HOUR: Duration = Duration::from_secs(3600);

pub async fn write(backend: &dyn Backend, cipher: &Cipher, value: u32) {
    let (_, etag) = USERS.get::<u32>(backend, cipher, "a").await.unwrap();
    let cas = USERS.put(backend, cipher, "a", &value, etag.as_deref()).await.unwrap();
    assert_eq!(cas, Cas::Ok);
}

pub async fn value(backend: &dyn Backend, cipher: &Cipher) -> Option<u32> {
    USERS.get(backend, cipher, "a").await.unwrap().0
}

pub async fn keys(backend: &dyn Backend) -> Vec<String> {
    let listed = backend.list_prefix("users/.deleted/").await.unwrap();
    listed.into_iter().map(|(key, _)| key).collect()
}

pub async fn record(backend: &dyn Backend, cipher: &Cipher, key: &str) -> Value {
    get_json::<Value>(backend, key, cipher).await.unwrap().0
}

pub async fn sweep_with(backend: &dyn Backend, cipher: &Cipher, retry_age: Duration, purge_age: Duration) -> GcReport {
    tokio::time::sleep(Duration::from_millis(5)).await;
    let config = GcConfig::default()
        .with_tombstone_retry_age(retry_age)
        .with_tombstone_purge_age(purge_age);
    sweep(backend, cipher, &USERS, &config).await.unwrap()
}

/// A fault that tells it was reached and never goes on.
pub fn dies() -> (Fault, oneshot::Receiver<()>) {
    let (reached, waiting) = oneshot::channel();
    let stop: BoxFuture<'static, ()> = Box::pin(async move {
        reached.send(()).unwrap();
        std::future::pending().await
    });
    (Fault::After(stop), waiting)
}

/// Deletes until the fault that [`dies`] made is reached.
async fn delete_and_die(backend: Arc<Faulty>, cipher: Arc<Cipher>, waiting: oneshot::Receiver<()>) {
    let users = USERS;
    tokio::select! {
        _ = users.delete(backend.as_ref(), &cipher, "a") => panic!("it was meant to die"),
        _ = waiting => {}
    }
}

/// A delete of 1 whose tombstone lands once 1 has been replaced by 2 and another
/// delete has removed that one, both dying before they settled theirs. Returns the
/// keys of the tombstones, that of 1 first.
async fn both_died(backend: &Arc<Faulty>, cipher: &Arc<Cipher>) -> Vec<String> {
    write(backend.as_ref(), cipher, 1).await;
    let (slow, other) = (backend.sibling(), backend.sibling());
    let (stop_slow, slow_died) = dies();
    let (faulty, other_cipher) = (slow.clone(), cipher.clone());
    let meanwhile = async move {
        // The times recorded are in milliseconds.
        tokio::time::sleep(Duration::from_millis(5)).await;
        write(other.as_ref(), &other_cipher, 2).await;
        let (stop, died) = dies();
        other.next(Op::Get, OWN, stop);
        delete_and_die(other, other_cipher, died).await;
        faulty.next(Op::Get, ENTRY, stop_slow);
    };
    slow.next(Op::Put, OWN, Fault::After(Box::pin(meanwhile)));
    delete_and_die(slow, cipher.clone(), slow_died).await;

    let b = backend.as_ref();
    assert_eq!(value(b, cipher).await, None);
    let keys = keys(b).await;
    assert_eq!(keys.len(), 2);
    for key in &keys {
        assert_eq!(record(b, cipher, key).await["purge_state"], "Pending");
    }
    keys
}

#[tokio::test]
async fn of_two_deletes_that_died_the_one_of_the_newer_value_counts() {
    for sweeps in 0..4 {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = Faulty::new(dir.path());
        both_died(&backend, &cipher).await;
        let b = backend.as_ref();
        for _ in 0..sweeps {
            assert!(sweep_with(b, &cipher, Duration::ZERO, 24 * HOUR).await.is_complete());
        }
        USERS.restore::<u32>(b, &cipher, "a").await.unwrap();
        assert_eq!(value(b, &cipher).await, Some(2), "after {sweeps} sweeps");
        assert!(keys(b).await.is_empty());
    }
}

/// Settling the older one alone must not make it look like the one that was confirmed.
#[tokio::test]
async fn a_sweep_between_the_ages_of_two_deletes_that_died_keeps_the_newer() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let older = both_died(&backend, &cipher).await.remove(0);
    let b = backend.as_ref();
    let mut aged = record(b, &cipher, &older).await;
    for time in ["deleted_at_ms", "read_at_ms"] {
        aged[time] = Value::from(aged[time].as_u64().unwrap() - 7_200_000);
    }
    let (_, etag) = b.get(&older).await.unwrap();
    let stored = put_json(b, &older, &aged, etag.as_deref(), &cipher).await.unwrap();
    assert_eq!(stored, Cas::Ok);

    assert!(sweep_with(b, &cipher, HOUR, 24 * HOUR).await.is_complete());
    assert!(USERS.retry_pending_purge(b, &cipher, "a").await.unwrap());
    assert!(sweep_with(b, &cipher, Duration::ZERO, 24 * HOUR).await.is_complete());
    assert_eq!(keys(b).await.len(), 1);
    USERS.restore::<u32>(b, &cipher, "a").await.unwrap();
    assert_eq!(value(b, &cipher).await, Some(2));
}

pub const SHARED: &str = "users/.deleted/a.json";

/// Creates and deletes 1, with its tombstone as v0.7.1 stored it.
pub async fn deleted_by_v0_7_1(backend: &dyn Backend, cipher: &Cipher) {
    write(backend, cipher, 1).await;
    USERS.delete(backend, cipher, "a").await.unwrap();
    let key = keys(backend).await.remove(0);
    let mut old = record(backend, cipher, &key).await;
    for new in ["format", "name", "seen", "read_at_ms"] {
        old.as_object_mut().unwrap().remove(new);
    }
    assert_eq!(put_json(backend, SHARED, &old, None, cipher).await.unwrap(), Cas::Ok);
    backend.delete(&key).await.unwrap().ensure_complete().unwrap();
}

pub async fn move_tombstones(backend: &dyn Backend, cipher: &Cipher) {
    let options = ApplyOptions::default().with_steps([Step::MoveTombstones]);
    let report = apply(backend, cipher, &options).await.unwrap();
    assert!(report.is_complete(), "{report:?}");
}

/// Undoes or forgets the delete, or restores a backup over it.
pub async fn undo(how: &str, backend: &dyn Backend, cipher: &Cipher) {
    match how {
        "restore" => USERS.restore::<u32>(backend, cipher, "a").await.unwrap(),
        "forget" => assert!(USERS.forget_tombstone(backend, cipher, "a").await.unwrap()),
        _ => bring_back(backend, cipher).await,
    }
}

pub async fn back_up(backend: &dyn Backend, cipher: &Cipher) {
    let (from, to) = (Source::new(backend, cipher), Destination::new(backend, cipher));
    backup_collection(from, to, &USERS, "one", BackupOptions::default())
        .await
        .unwrap();
    // The delete is to be later than the backup.
    tokio::time::sleep(Duration::from_millis(5)).await;
}

pub async fn bring_back(backend: &dyn Backend, cipher: &Cipher) {
    let (from, to) = (Source::new(backend, cipher), Destination::new(backend, cipher));
    let options = RestoreOptions::default().on_existing(OnExisting::Overwrite);
    restore_collection(from, to, &USERS, "one", options).await.unwrap();
}

pub const UNDOING: [&str; 3] = ["restore", "forget", "backup"];

/// Leaves a delete of v0.7.1 of an entry that a backup has.
pub async fn backed_up_and_deleted(backend: &dyn Backend, cipher: &Cipher) {
    write(backend, cipher, 1).await;
    back_up(backend, cipher).await;
    let (_, etag) = backend.get(ENTRY).await.unwrap();
    assert_eq!(backend.delete_cas(ENTRY, &etag.unwrap()).await.unwrap(), Cas::Ok);
    deleted_by_v0_7_1(backend, cipher).await;
}

/// The move has read the tombstone and not stored its copy yet.
#[tokio::test]
async fn a_delete_undone_while_its_tombstone_is_moved_leaves_none() {
    for how in UNDOING {
        for conditional in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let (backend, cipher) = Faulty::new(dir.path());
            backed_up_and_deleted(backend.as_ref(), &cipher).await;
            let (other, other_cipher) = (backend.sibling(), cipher.clone());
            let meanwhile = async move { undo(how, other.as_ref(), &other_cipher).await };
            backend.next(Op::Put, OWN, Fault::After(Box::pin(meanwhile)));
            if conditional {
                move_tombstones(backend.as_ref(), &cipher).await;
            } else {
                move_tombstones(&Marking::new(&backend, "/.deleted/.by-hash/"), &cipher).await;
            }
            assert!(!backend.has_faults());
            assert_eq!(
                keys(backend.as_ref()).await,
                Vec::<String>::new(),
                "{how}, {conditional}"
            );
        }
    }
}

/// The other way round: all of the move happens once the tombstones were read. Not
/// with a backup, whose restore keeps a move from starting.
#[tokio::test]
async fn a_tombstone_moved_while_its_delete_is_undone_goes_too() {
    for how in ["restore", "forget"] {
        for conditional in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let (backend, cipher) = Faulty::new(dir.path());
            backed_up_and_deleted(backend.as_ref(), &cipher).await;
            let (other, other_cipher) = (backend.sibling(), cipher.clone());
            let meanwhile = async move { move_tombstones(other.as_ref(), &other_cipher).await };
            // Where each has read the tombstones and has yet to remove them.
            let (op, key) = match how {
                "forget" if conditional => (Op::DeleteCas, SHARED),
                // Where it says that it is the one removing it.
                "forget" => (Op::Put, SHARED),
                _ => (Op::Put, ENTRY),
            };
            backend.next(op, key, Fault::After(Box::pin(meanwhile)));
            if conditional {
                undo(how, backend.as_ref(), &cipher).await;
            } else {
                undo(how, &Unconditional(backend.clone()), &cipher).await;
            }
            assert!(!backend.has_faults());
            assert_eq!(
                keys(backend.as_ref()).await,
                Vec::<String>::new(),
                "{how}, {conditional}"
            );
        }
    }
}

/// Neither may take the copy for a leftover because the other one finished.
#[tokio::test]
async fn two_moves_at_once_keep_the_tombstone() {
    for once_copied in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = Faulty::new(dir.path());
        deleted_by_v0_7_1(backend.as_ref(), &cipher).await;
        let (other, other_cipher) = (backend.sibling(), cipher.clone());
        let whole_move = async move { move_tombstones(other.as_ref(), &other_cipher).await };
        if once_copied {
            let faulty = backend.clone();
            let then = async move { faulty.next(Op::Get, SHARED, Fault::After(Box::pin(whole_move))) };
            backend.next(Op::Put, OWN, Fault::After(Box::pin(then)));
        } else {
            backend.next(Op::Put, OWN, Fault::After(Box::pin(whole_move)));
        }
        move_tombstones(backend.as_ref(), &cipher).await;
        assert!(!backend.has_faults());

        let b = backend.as_ref();
        assert_eq!(keys(b).await.len(), 1, "{once_copied}");
        USERS.restore::<u32>(b, &cipher, "a").await.unwrap();
        assert_eq!(value(b, &cipher).await, Some(1));
        assert!(keys(b).await.is_empty());
    }
}

/// The copy says the delete is done, and moving on must not make it owed again.
#[tokio::test]
async fn an_interrupted_move_is_finished_with_the_copy_as_it_is() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let b = backend.as_ref();
    deleted_by_v0_7_1(b, &cipher).await;
    let settled = record(b, &cipher, SHARED).await;
    let mut owed = settled.clone();
    owed["purge_state"] = Value::from("Pending");
    let (_, etag) = b.get(SHARED).await.unwrap();
    let stored = put_json(b, SHARED, &owed, etag.as_deref(), &cipher).await.unwrap();
    assert_eq!(stored, Cas::Ok);
    backend.next(Op::DeleteCas, SHARED, Fault::Fail);
    let options = ApplyOptions::default().with_steps([Step::MoveTombstones]);
    let failed = apply(b, &cipher, &options).await.unwrap();
    assert!(matches!(
        failed.outcome(Step::MoveTombstones),
        Some(StepOutcome::Failed { .. })
    ));
    let copy = keys(b).await.remove(0);
    let mut done = record(b, &cipher, &copy).await;
    done["purge_state"] = Value::from("Purged");
    let (_, etag) = b.get(&copy).await.unwrap();
    let stored = put_json(b, &copy, &done, etag.as_deref(), &cipher).await.unwrap();
    assert_eq!(stored, Cas::Ok);

    move_tombstones(b, &cipher).await;
    assert_eq!(keys(b).await, [copy.as_str()]);
    assert_eq!(record(b, &cipher, &copy).await["purge_state"], "Purged");
}

#[tokio::test]
async fn only_one_of_two_calls_at_once_forgets_a_tombstone() {
    for of_v0_7_1 in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = Faulty::new(dir.path());
        let b = backend.as_ref();
        if of_v0_7_1 {
            deleted_by_v0_7_1(b, &cipher).await;
        } else {
            write(b, &cipher, 1).await;
            USERS.delete(b, &cipher, "a").await.unwrap();
        }
        let (other, other_cipher) = (backend.sibling(), cipher.clone());
        let first = async move {
            let forgotten = USERS.forget_tombstone(other.as_ref(), &other_cipher, "a").await;
            assert!(forgotten.unwrap());
        };
        // Once both have read it.
        let key = keys(b).await.remove(0);
        backend.next(Op::DeleteCas, &key, Fault::After(Box::pin(first)));
        assert!(!USERS.forget_tombstone(b, &cipher, "a").await.unwrap());
        assert!(!backend.has_faults());
    }
}

#[tokio::test]
async fn only_one_of_two_sweeps_at_once_counts_a_tombstone() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let b = backend.as_ref();
    write(b, &cipher, 1).await;
    USERS.delete(b, &cipher, "a").await.unwrap();
    let (other, other_cipher) = (backend.sibling(), cipher.clone());
    let first = async move {
        let report = sweep_with(other.as_ref(), &other_cipher, Duration::ZERO, Duration::ZERO).await;
        assert_eq!(report.tombstones_forgotten, 1);
    };
    backend.next(Op::DeleteCas, OWN, Fault::After(Box::pin(first)));
    let report = sweep_with(b, &cipher, Duration::ZERO, Duration::ZERO).await;
    assert!(!backend.has_faults());
    assert_eq!(report, GcReport::default());
}

/// Sealed again while the call was at it, it is still the tombstone of that delete.
#[tokio::test]
async fn a_tombstone_that_changes_while_it_is_forgotten_goes_all_the_same() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let b = backend.as_ref();
    write(b, &cipher, 1).await;
    USERS.delete(b, &cipher, "a").await.unwrap();
    let (other, other_cipher) = (backend.sibling(), cipher.clone());
    let key = keys(b).await.remove(0);
    let reseal = async move {
        let same = record(other.as_ref(), &other_cipher, &key).await;
        let (_, etag) = other.get(&key).await.unwrap();
        let stored = put_json(other.as_ref(), &key, &same, etag.as_deref(), &other_cipher).await;
        assert_eq!(stored.unwrap(), Cas::Ok);
    };
    backend.next(Op::DeleteCas, OWN, Fault::After(Box::pin(reseal)));
    assert!(USERS.forget_tombstone(b, &cipher, "a").await.unwrap());
    assert!(!backend.has_faults());
    assert!(keys(b).await.is_empty());
}

/// Its key only has a hash of the name.
#[tokio::test]
async fn a_tombstone_that_does_not_open_says_whose_it_is() {
    for recorded in ["creation and history", "history", "nothing"] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = Faulty::new(dir.path());
        let b = backend.as_ref();
        let name = "someone/else";
        for name in ["a", name] {
            assert_eq!(USERS.put(b, &cipher, name, &1u32, None).await.unwrap(), Cas::Ok);
        }
        if recorded == "nothing" {
            USERS.delete_without_archive(b, &cipher, name).await.unwrap();
        } else {
            USERS.delete(b, &cipher, name).await.unwrap();
        }
        if recorded != "creation and history" {
            b.delete("users/.created/someone/else.json")
                .await
                .unwrap()
                .ensure_complete()
                .unwrap();
        }
        let key = keys(b).await.remove(0);
        let (_, etag) = b.get(&key).await.unwrap();
        let damaged = b.put_cas(&key, b"damaged".to_vec(), etag.as_deref()).await;
        assert_eq!(damaged.unwrap(), Cas::Ok);

        let error = USERS.list_tombstones(b, &cipher).await.unwrap_err();
        let whose = if recorded == "nothing" { &key } else { name };
        let expected = format!("reading the tombstone of {whose}");
        assert_eq!(error.to_string(), expected, "{recorded}");
        assert!(format!("{error:#}").contains(&key), "{error:#}");
    }
}

/// Deletes 1 with the request that would do it lost on its way.
async fn owed_delete(backend: &Faulty, cipher: &Cipher) {
    write(backend, cipher, 1).await;
    backend.next(Op::DeleteCas, ENTRY, Fault::Fail);
    assert!(USERS.delete(backend, cipher, "a").await.is_err());
}

#[tokio::test]
async fn only_one_of_two_sweeps_at_once_counts_a_delete_it_finished() {
    for conditional in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = Faulty::new(dir.path());
        owed_delete(&backend, &cipher).await;
        if !conditional {
            // Such a store can't finish it, only see that it is.
            backend.delete(ENTRY).await.unwrap().ensure_complete().unwrap();
        }
        let (other, other_cipher) = (backend.sibling(), cipher.clone());
        let first = async move {
            let report = sweep_with(other.as_ref(), &other_cipher, Duration::ZERO, HOUR).await;
            assert_eq!((report.tombstones_retried, report.tombstones_purged_now), (1, 1));
        };
        // Once both have found the entry gone.
        backend.next(Op::Put, OWN, Fault::After(Box::pin(first)));
        let store = Unconditional(backend.clone());
        let store: &dyn Backend = if conditional { backend.as_ref() } else { &store };
        let report = sweep_with(store, &cipher, Duration::ZERO, HOUR).await;
        assert!(!backend.has_faults());
        assert_eq!(report, GcReport::default(), "{conditional}");
        assert!(USERS.retry_pending_purge(store, &cipher, "a").await.unwrap());
    }
}

/// Another sweep having finished it is no reason to say that it isn't.
#[tokio::test]
async fn settling_deletes_next_to_a_sweep_leaves_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    owed_delete(&backend, &cipher).await;
    let (other, other_cipher) = (backend.sibling(), cipher.clone());
    let first = async move {
        let report = sweep_with(other.as_ref(), &other_cipher, Duration::ZERO, HOUR).await;
        assert_eq!(report.tombstones_purged_now, 1);
    };
    backend.next(Op::Put, OWN, Fault::After(Box::pin(first)));
    tokio::time::sleep(Duration::from_millis(5)).await;
    let users = USERS;
    let options = ApplyOptions::default()
        .with_steps([Step::SettleDeletes])
        .with_collections([&users]);
    let report = apply(backend.as_ref(), &cipher, &options).await.unwrap();
    assert!(!backend.has_faults());
    assert!(report.is_complete(), "{report:?}");
    let outcome = report.outcome(Step::SettleDeletes);
    assert_eq!(outcome, Some(&StepOutcome::done(0)));
}
