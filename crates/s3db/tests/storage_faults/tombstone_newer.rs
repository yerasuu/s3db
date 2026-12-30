//! Tombstones that a newer version of s3db wrote, before a call that removes those of a name
//! or during it. Only that version can tell what they say, so they stay, and never as the
//! last: whatever goes by the last tombstone would fail then.

use crate::faulty::{Fault, Faulty, Op};
use crate::tombstone_forgets::store;
use crate::tombstone_races::{
    ENTRY, HOUR, OWN, SHARED, USERS, back_up, bring_back, deleted_by_v0_7_1, dies, keys, move_tombstones, record,
    sweep_with, value, write,
};
use futures::future::BoxFuture;
use s3db::backup::{BackupOptions, Destination, Source, backup_collection};
use s3db::compat::{ApplyOptions, Step, StepOutcome, apply};
use s3db::{Backend, Cas, Cipher, ErrorKind, GcReport, PurgeState, put_json};
use serde_json::{Value, json};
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
    assert_eq!(report.unmigrated.total(), 1, "{report:?}");
    assert_eq!(report.unmigrated.kept()[0].key, SHARED);
    assert_eq!(record(backend.as_ref(), &cipher, SHARED).await["format"], 99);
}

/// Stores `record` at `key`, over what is there.
async fn set(backend: &dyn Backend, cipher: &Cipher, key: &str, record: &Value) {
    let (_, etag) = backend.get(key).await.unwrap();
    let stored = put_json(backend, key, record, etag.as_deref(), cipher).await;
    assert_eq!(stored.unwrap(), Cas::Ok);
}

/// The tombstones of two deletes of `a`, that of 1 and that of 2.
struct TwoDeletes {
    earlier: String,
    /// What `earlier` holds, in the format of this version.
    readable: Value,
    last: String,
}

/// Deletes 1 and then 2, the second without reaching the entry if `is_owed`. The first
/// tombstone stays, `state` being what it says, written by a newer version if `is_newer`.
async fn two_deletes(backend: &Faulty, cipher: &Cipher, state: &str, is_owed: bool, is_newer: bool) -> TwoDeletes {
    let earlier = delete(backend, cipher).await;
    let mut readable = record(backend, cipher, &earlier).await;
    readable["purge_state"] = json!(state);
    write(backend, cipher, 2).await;
    if is_owed {
        backend.next(Op::DeleteCas, ENTRY, Fault::Fail);
    }
    assert_eq!(USERS.delete(backend, cipher, "a").await.is_err(), is_owed);
    let last = keys(backend).await.remove(0);
    let mut stored = readable.clone();
    if is_newer {
        stored["format"] = json!(99);
    }
    set(backend, cipher, &earlier, &stored).await;
    assert_eq!(keys(backend).await, [earlier.clone(), last.clone()]);
    TwoDeletes {
        earlier,
        readable,
        last,
    }
}

/// Checks that the last tombstone of `a` can be read, by a listing and by a backup.
async fn assert_listed(backend: &dyn Backend, cipher: &Cipher, id: &str) {
    let listed = USERS.list_tombstones(backend, cipher).await.unwrap();
    let states: Vec<_> = listed.iter().map(|(name, last)| (&**name, last.purge_state)).collect();
    assert_eq!(states, [("a", PurgeState::Purged)]);
    let (from, to) = (Source::new(backend, cipher), Destination::new(backend, cipher));
    let taken = backup_collection(from, to, &USERS, id, BackupOptions::default()).await;
    assert_eq!(taken.unwrap().tombstone_count, 1);
}

#[tokio::test]
async fn a_later_delete_leaves_an_earlier_tombstone_of_a_newer_version() {
    for conditional in [true, false] {
        for how in ["delete", "without archive", "backup"] {
            // Such a store deletes no entry, only a driver of this crate does there.
            if !conditional && how != "backup" {
                continue;
            }
            let dir = tempfile::tempdir().unwrap();
            let (backend, cipher) = Faulty::new(dir.path());
            let two = two_deletes(&backend, &cipher, "Purged", false, false).await;
            let store = store(backend.clone(), conditional);
            let b = store.as_ref();
            back_up(b, &cipher).await;
            let mut newer = two.readable.clone();
            newer["format"] = json!(99);
            set(b, &cipher, &two.earlier, &newer).await;
            let before = b.get(&two.earlier).await.unwrap();

            match how {
                "delete" => {
                    write(b, &cipher, 3).await;
                    assert_eq!(USERS.delete(b, &cipher, "a").await.unwrap(), PurgeState::Purged);
                }
                "without archive" => {
                    write(b, &cipher, 3).await;
                    let deleted = USERS.delete_without_archive(b, &cipher, "a").await;
                    assert_eq!(deleted.unwrap(), PurgeState::Purged);
                }
                _ => bring_back(b, &cipher).await,
            }

            assert_eq!(b.get(&two.earlier).await.unwrap(), before, "{conditional}, {how}");
            let left = keys(b).await;
            assert_eq!(left.len(), 2, "{conditional}, {how}");
            assert!(!left.contains(&two.last), "{conditional}, {how}");
            assert_eq!(value(b, &cipher).await, None);
            assert_listed(b, &cipher, "after").await;
            let restored = USERS.restore::<u32>(b, &cipher, "a").await;
            let expected = match how {
                "delete" => Some(3),
                "without archive" => None,
                _ => Some(2),
            };
            assert_eq!(restored.is_ok(), expected.is_some(), "{conditional}, {how}");
            assert_eq!(value(b, &cipher).await, expected, "{conditional}, {how}");
        }
    }
}

/// The last tombstone stays with it, and no sweep may take it for a delete to finish, also
/// if it was one, nor remove it for its age.
#[tokio::test]
async fn an_entry_brought_back_stays_with_an_earlier_tombstone_of_a_newer_version() {
    for conditional in [true, false] {
        for state in ["Purged", "Pending"] {
            for is_owed in [false, true] {
                for is_backup in [false, true] {
                    let case = format!("{conditional}, {state}, {is_owed}, {is_backup}");
                    let dir = tempfile::tempdir().unwrap();
                    let (backend, cipher) = Faulty::new(dir.path());
                    if is_backup {
                        write(backend.as_ref(), &cipher, 7).await;
                        back_up(backend.as_ref(), &cipher).await;
                    }
                    let two = two_deletes(&backend, &cipher, state, is_owed, true).await;
                    let store = store(backend.clone(), conditional);
                    let b = store.as_ref();
                    let before = b.get(&two.earlier).await.unwrap();

                    let expected = if is_backup {
                        bring_back(b, &cipher).await;
                        Some(7)
                    } else {
                        USERS.restore::<u32>(b, &cipher, "a").await.unwrap();
                        Some(2)
                    };

                    let both = [two.earlier.clone(), two.last.clone()];
                    assert_eq!(value(b, &cipher).await, expected, "{case}");
                    assert_eq!(keys(b).await, both, "{case}");
                    assert_eq!(record(b, &cipher, &two.last).await["purge_state"], "Purged", "{case}");
                    assert_listed(b, &cipher, "after").await;
                    for _ in 0..2 {
                        let report = sweep_with(b, &cipher, Duration::ZERO, Duration::ZERO).await;
                        assert_left(b, &cipher, &report, &two.earlier).await;
                        assert_eq!(report.tombstones_retried, 0, "{case}");
                    }
                    assert_eq!(value(b, &cipher).await, expected, "{case}");
                    assert_eq!(keys(b).await, both, "{case}");
                    assert_eq!(b.get(&two.earlier).await.unwrap(), before, "{case}");
                    assert_listed(b, &cipher, "swept").await;
                    if !is_backup {
                        USERS.restore::<u32>(b, &cipher, "a").await.unwrap();
                    }

                    // The version that can read both is done with them, and not with the entry.
                    set(b, &cipher, &two.earlier, &two.readable).await;
                    for _ in 0..2 {
                        let report = sweep_with(b, &cipher, Duration::ZERO, Duration::ZERO).await;
                        assert!(report.is_complete(), "{case}: {report:?}");
                    }
                    assert_eq!(value(b, &cipher).await, expected, "{case}");
                    assert!(keys(b).await.is_empty(), "{case}");
                }
            }
        }
    }
}

/// With the last one gone, a listing would fail and the newer version restore 1.
#[tokio::test]
async fn forgetting_changes_nothing_with_an_earlier_tombstone_of_a_newer_version() {
    for conditional in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = Faulty::new(dir.path());
        let two = two_deletes(&backend, &cipher, "Purged", false, true).await;
        let store = store(backend, conditional);
        let b = store.as_ref();
        let stored = [b.get(&two.earlier).await.unwrap(), b.get(&two.last).await.unwrap()];

        assert!(!USERS.forget_tombstone(b, &cipher, "a").await.unwrap());

        let after = [b.get(&two.earlier).await.unwrap(), b.get(&two.last).await.unwrap()];
        assert_eq!(after, stored);
        assert_listed(b, &cipher, "after").await;
        USERS.restore::<u32>(b, &cipher, "a").await.unwrap();
        assert_eq!(value(b, &cipher).await, Some(2));
    }
}

/// As with one that was there before the call.
#[tokio::test]
async fn an_earlier_tombstone_that_a_newer_version_has_just_written_keeps_the_last() {
    for conditional in [true, false] {
        for how in ["restore", "forget", "delete"] {
            // Such a store deletes no entry, only a driver of this crate does there.
            if !conditional && how == "delete" {
                continue;
            }
            let dir = tempfile::tempdir().unwrap();
            let (backend, cipher) = Faulty::new(dir.path());
            let two = two_deletes(&backend, &cipher, "Purged", false, false).await;
            let store = store(backend.clone(), conditional);
            let b = store.as_ref();
            if how == "delete" {
                write(b, &cipher, 3).await;
            }
            let upgrade = upgrade(&backend, &cipher, &two.earlier);
            backend.next(removal(conditional), &two.earlier, Fault::After(upgrade));

            match how {
                "restore" => USERS.restore::<u32>(b, &cipher, "a").await.unwrap(),
                "forget" => assert!(!USERS.forget_tombstone(b, &cipher, "a").await.unwrap()),
                _ => drop(USERS.delete(b, &cipher, "a").await.unwrap()),
            }

            assert!(!backend.has_faults(), "{conditional}, {how}");
            assert_eq!(
                record(b, &cipher, &two.earlier).await["format"],
                99,
                "{conditional}, {how}"
            );
            assert_eq!(keys(b).await.len(), 2, "{conditional}, {how}");
            assert_eq!(value(b, &cipher).await, (how == "restore").then_some(2));
            assert_listed(b, &cipher, "after").await;
        }
    }
}

/// The last one is then the copy of another that goes, which would take it along.
#[tokio::test]
async fn restoring_keeps_the_last_tombstone_also_if_it_is_a_copy_being_made() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let b = backend.as_ref();
    deleted_by_v0_7_1(b, &cipher).await;
    let mover = backend.sibling();
    let (stop, died) = dies();
    mover.next(Op::DeleteCas, SHARED, stop);
    tokio::select! {
        () = move_tombstones(mover.as_ref(), &cipher) => panic!("it was meant to die"),
        _ = died => {}
    }
    let copy = keys(b).await.into_iter().find(|key| key != SHARED).unwrap();
    let (of_name, _) = copy.rsplit_once('/').unwrap();
    let earlier = format!("{of_name}/{:016x}-{:016x}.json", 0, 1);
    let mut newer = record(b, &cipher, &copy).await;
    newer["format"] = json!(99);
    set(b, &cipher, &earlier, &newer).await;

    USERS.restore::<u32>(b, &cipher, "a").await.unwrap();

    assert_eq!(value(b, &cipher).await, Some(1));
    assert_eq!(keys(b).await, [earlier, copy]);
    assert_listed(b, &cipher, "after").await;
}
