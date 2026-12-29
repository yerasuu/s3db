//! Tombstones that a newer version of s3db writes again while a call is removing them.
//! Only that version can tell what they say by then, so they stay.

use crate::faulty::{Fault, Faulty, Op};
use crate::tombstone_forgets::store;
use crate::tombstone_races::{HOUR, OWN, SHARED, USERS, deleted_by_v0_7_1, keys, record, sweep_with, value, write};
use futures::future::BoxFuture;
use s3db::compat::{ApplyOptions, Step, StepOutcome, apply};
use s3db::{Backend, Cas, Cipher, ErrorKind, GcReport, put_json};
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;

/// What a newer version does to the tombstone at `key`, as another process.
fn upgrade(backend: &Arc<Faulty>, cipher: &Arc<Cipher>, key: &str) -> BoxFuture<'static, ()> {
    let (other, cipher, key) = (backend.sibling(), cipher.clone(), key.to_string());
    Box::pin(async move {
        let mut newer = record(other.as_ref(), &cipher, &key).await;
        newer["format"] = json!(99);
        let (_, etag) = other.get(&key).await.unwrap();
        let stored = put_json(other.as_ref(), &key, &newer, etag.as_deref(), &cipher).await;
        assert_eq!(stored.unwrap(), Cas::Ok);
    })
}

/// The request that removing a tombstone begins with.
fn removal(conditional: bool) -> Op {
    if conditional { Op::DeleteCas } else { Op::Put }
}

/// Deletes `a`, and returns the key of its tombstone.
async fn delete(backend: &Faulty, cipher: &Cipher) -> String {
    write(backend, cipher, 1).await;
    USERS.delete(backend, cipher, "a").await.unwrap();
    keys(backend).await.remove(0)
}

/// Checks that `report` has the tombstone at `key` as a newer version's and nothing else
/// left, and that it is still there.
async fn assert_left(backend: &dyn Backend, cipher: &Cipher, report: &GcReport, key: &str) {
    let left: Vec<_> = report.unreadable.iter().map(|left| (&*left.key, left.kind)).collect();
    assert_eq!(left, [(key, ErrorKind::Config)], "{report:?}");
    assert_eq!(
        (
            report.tombstones_forgotten,
            report.tombstones_replaced,
            report.tombstones_forget_failed
        ),
        (0, 0, 0)
    );
    assert!(!report.is_complete());
    assert_eq!(record(backend, cipher, key).await["format"], 99);
}

#[tokio::test]
async fn a_sweep_leaves_an_old_tombstone_that_a_newer_version_has_just_written() {
    for conditional in [true, false] {
        for is_shared in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let (backend, cipher) = Faulty::new(dir.path());
            let key = if is_shared {
                deleted_by_v0_7_1(backend.as_ref(), &cipher).await;
                SHARED.to_string()
            } else {
                delete(&backend, &cipher).await
            };
            backend.next(
                removal(conditional),
                &key,
                Fault::After(upgrade(&backend, &cipher, &key)),
            );

            let store = store(backend.clone(), conditional);
            let report = sweep_with(store.as_ref(), &cipher, HOUR, Duration::ZERO).await;

            assert!(!backend.has_faults(), "{conditional}, {is_shared}");
            assert_left(backend.as_ref(), &cipher, &report, &key).await;
        }
    }
}

/// The last one stays too, or the earlier would be taken for it.
#[tokio::test]
async fn a_sweep_leaves_an_earlier_tombstone_that_a_newer_version_has_just_written() {
    for conditional in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = Faulty::new(dir.path());
        let last = delete(&backend, &cipher).await;
        let copied = record(backend.as_ref(), &cipher, &last).await;
        let (of_name, _) = last.rsplit_once('/').unwrap();
        let earlier = format!("{of_name}/{:016x}-{:016x}.json", 1, 1);
        let stored = put_json(backend.as_ref(), &earlier, &copied, None, &cipher).await;
        assert_eq!(stored.unwrap(), Cas::Ok);
        let upgrade = upgrade(&backend, &cipher, &earlier);
        backend.next(removal(conditional), &earlier, Fault::After(upgrade));

        let store = store(backend.clone(), conditional);
        let report = sweep_with(store.as_ref(), &cipher, HOUR, Duration::ZERO).await;

        assert!(!backend.has_faults(), "{conditional}");
        assert_left(backend.as_ref(), &cipher, &report, &earlier).await;
        assert_eq!(keys(backend.as_ref()).await, [earlier, last]);
    }
}

/// Without a conditional delete, a removal that somebody else began is finished by a plain
/// one, with no write before it that would notice.
#[tokio::test]
async fn a_removal_begun_by_another_call_is_not_finished_on_what_a_newer_version_wrote() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let key = delete(&backend, &cipher).await;
    let store = store(backend.clone(), false);
    backend.next(Op::Delete, &key, Fault::Fail);
    assert!(USERS.forget_tombstone(store.as_ref(), &cipher, "a").await.is_err());
    assert!(record(backend.as_ref(), &cipher, &key).await["removed_by"].is_string());
    // One of another name, which the sweep reads in between.
    let created = USERS.put(backend.as_ref(), &cipher, "g", &1u32, None).await;
    assert_eq!(created.unwrap(), Cas::Ok);
    USERS.delete(backend.as_ref(), &cipher, "g").await.unwrap();
    let between = keys(backend.as_ref()).await.into_iter().find(|other| *other != key);
    let between = between.unwrap();
    assert!(key < between, "the sweep reads them in this order");
    let upgrade = upgrade(&backend, &cipher, &key);
    backend.next(Op::Get, &between, Fault::After(upgrade));

    let report = sweep_with(store.as_ref(), &cipher, HOUR, Duration::ZERO).await;

    assert!(!backend.has_faults());
    assert_eq!(report.tombstones_forgotten, 1, "that of g");
    let left: Vec<_> = report.unreadable.iter().map(|left| (&left.key, left.kind)).collect();
    assert_eq!(left, [(&key, ErrorKind::Config)]);
    assert_eq!(record(backend.as_ref(), &cipher, &key).await["format"], 99);
}

/// The caller is told, since the tombstone goes on saying that the entry is deleted.
#[tokio::test]
async fn restoring_and_forgetting_fail_on_a_tombstone_that_a_newer_version_has_just_written() {
    for is_restore in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = Faulty::new(dir.path());
        let key = delete(&backend, &cipher).await;
        backend.next(Op::DeleteCas, OWN, Fault::After(upgrade(&backend, &cipher, &key)));

        let b = backend.as_ref();
        let error = if is_restore {
            USERS.restore::<u32>(b, &cipher, "a").await.unwrap_err()
        } else {
            USERS.forget_tombstone(b, &cipher, "a").await.unwrap_err()
        };

        assert!(!backend.has_faults());
        assert_eq!(ErrorKind::of(&error), ErrorKind::Config, "{error:#}");
        assert!(format!("{error:#}").contains("newer version of s3db"), "{error:#}");
        assert_eq!(value(b, &cipher).await, is_restore.then_some(1));
        assert_eq!(record(b, &cipher, &key).await["format"], 99);
    }
}

/// Reported as one left behind, so the step goes on with the others.
#[tokio::test]
async fn a_move_leaves_a_tombstone_that_a_newer_version_has_just_written() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    deleted_by_v0_7_1(backend.as_ref(), &cipher).await;
    backend.next(Op::DeleteCas, SHARED, Fault::After(upgrade(&backend, &cipher, SHARED)));

    let options = ApplyOptions::default().with_steps([Step::MoveTombstones]);
    let report = apply(backend.as_ref(), &cipher, &options).await.unwrap();

    assert!(!backend.has_faults());
    assert!(
        matches!(report.steps[0].1, StepOutcome::Done { changed: 0, .. }),
        "{report:?}"
    );
    assert_eq!(report.unmigrated.len(), 1, "{report:?}");
    assert_eq!(report.unmigrated[0].key, SHARED);
    assert_eq!(record(backend.as_ref(), &cipher, SHARED).await["format"], 99);
}
