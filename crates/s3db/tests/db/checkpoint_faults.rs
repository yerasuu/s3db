//! Storing a checkpoint, and opening from one, on a store that fails, and a process that dies on
//! the way. The clock is paused.

use super::checkpoint::{PREFIX, key, listed, stored, trim};
use super::commit::{WAIT, one, read, with_table};
use super::commit_faults::through_store;
use super::log::key as log_key;
use super::open::open;
use super::store::{Dying, Fault, Op, Store, objects};
use s3db::{Cas, ErrorKind};
use std::sync::{Arc, Mutex};
use std::time::Duration;

const SHORT: Duration = Duration::from_secs(5);

#[tokio::test(start_paused = true)]
async fn a_checkpoint_is_stored_once_whatever_happens_to_its_requests() {
    type Faults = fn() -> Vec<(Op, Fault)>;
    let cases: [(&str, Faults); 6] = [
        ("lost before", || vec![(Op::Put, Fault::Fail)]),
        ("lost after", || vec![(Op::Put, Fault::LandThenFail)]),
        ("repeated by a proxy", || vec![(Op::Put, Fault::Twice)]),
        ("lost, and the look too", || {
            vec![(Op::Put, Fault::LandThenFail), (Op::Get, Fault::Fail)]
        }),
        ("lost twice", || vec![(Op::Put, Fault::Fail), (Op::Put, Fault::Fail)]),
        ("held back", || vec![(Op::Put, Fault::Strand)]),
    ];
    for (what, faults) in cases {
        let (_dir, backend, store, database) = through_store().await;
        for (op, fault) in faults() {
            store.next(op, &key(1), fault);
        }
        assert_eq!(database.checkpoint().await.unwrap(), 1, "{what}");
        assert!(!store.has_faults(), "{what}");
        assert_eq!(stored(backend.as_ref(), 1).await.applied, 1, "{what}");
        if what == "held back" {
            assert_eq!(store.land_late().await, Cas::Conflict);
        }
        assert_eq!(open(backend).await.unwrap().snapshot().lsn(), 1);
    }
}

/// What it stores is what was read back, not what was sent.
#[tokio::test(start_paused = true)]
async fn a_checkpoint_that_was_altered_on_its_way_is_not_stored() {
    let (_dir, backend, store, database) = through_store().await;
    let alter = Fault::AlterThenFail(|body| body[40] ^= 1);
    store.next(Op::Put, &key(1), alter);
    // It is sent again.
    assert_eq!(database.checkpoint().await.unwrap(), 1);
    assert_eq!(stored(backend.as_ref(), 1).await.applied, 1);
}

#[tokio::test(start_paused = true)]
async fn a_store_that_does_not_take_a_checkpoint_changes_nothing() {
    let (_dir, backend, store, database) = through_store().await;
    database.commit(one("t", "k", "v"), WAIT).await.unwrap();
    let before = objects(backend.as_ref()).await;
    store.next(Op::Put, &key(2), Fault::Refuse);
    let error = database.checkpoint().await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Refused, "{error:#}");
    for (how, expected) in [
        (Dying::Before, ErrorKind::Unconfirmed),
        (Dying::Refused, ErrorKind::Refused),
    ] {
        store.go_down(how);
        let error = database.checkpoint().await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), expected, "{error:#}");
        store.come_back();
    }
    // Never taken, and never there.
    for _ in 0..8 {
        store.next(Op::Put, &key(2), Fault::Fail);
    }
    let error = database.checkpoint().await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Unconfirmed, "{error:#}");
    assert!(!store.has_faults());
    assert_eq!(objects(backend.as_ref()).await, before);
    assert_eq!(database.checkpoint().await.unwrap(), 2);
}

#[tokio::test(start_paused = true)]
async fn a_read_that_fails_while_opening_from_a_checkpoint_is_repeated() {
    let (_dir, backend, database) = with_table().await;
    database.commit(one("t", "k", "v"), WAIT).await.unwrap();
    assert!(database.flush(WAIT).await.unwrap());
    database.checkpoint().await.unwrap();
    trim(backend.as_ref(), 1..=2).await;
    for (op, at) in [
        (Op::List, PREFIX.to_string()),
        (Op::Get, key(3)),
        (Op::Get, log_key(3)),
        (Op::Get, log_key(4)),
    ] {
        let store = Store::over(&backend);
        store.next(op, &at, Fault::Fail);
        let opened = open(store.clone()).await.unwrap();
        assert_eq!(read(&opened.snapshot(), "t", "k").await.unwrap(), "v");
        assert!(!store.has_faults(), "{op:?} {at}");
        store.next(op, &at, Fault::Refuse);
        let error = open(store.clone()).await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Refused, "{op:?} {at}: {error:#}");
    }
}

/// One that arrives when its records are trimmed already, and a later one took its place.
#[tokio::test(start_paused = true)]
async fn a_checkpoint_that_arrives_late_does_no_harm() {
    let (_dir, backend, store, database) = through_store().await;
    database.commit(one("t", "k", "old"), WAIT).await.unwrap();
    store.next(Op::Put, &key(2), Fault::Strand);
    store.next(Op::Get, &key(2), Fault::Refuse);
    database.checkpoint().await.unwrap_err();
    database.commit(one("t", "k", "new"), WAIT).await.unwrap();
    assert!(database.flush(WAIT).await.unwrap());
    assert_eq!(database.checkpoint().await.unwrap(), 4);
    trim(backend.as_ref(), 1..=3).await;
    assert_eq!(store.land_late().await, Cas::Ok);
    assert_eq!(listed(backend.as_ref()).await, [2, 4]);
    let opened = open(backend).await.unwrap().snapshot();
    assert_eq!(read(&opened, "t", "k").await.unwrap(), "new");
}

/// Whatever request it dies at, what it was told is stored is there. Also once the records that the
/// newest checkpoint covers are trimmed.
#[tokio::test(start_paused = true)]
async fn a_process_that_dies_storing_checkpoints_loses_nothing() {
    for dying in [Dying::Before, Dying::After, Dying::Refused] {
        for request in 1.. {
            let (_dir, backend, _) = with_table().await;
            let store = Store::over(&backend);
            store.die_at(request, dying);
            let confirmed = Mutex::new(Vec::new());
            let life = async {
                for round in 0..3_u32 {
                    // From the last checkpoint each time.
                    let database = open(store.clone()).await?;
                    for part in ["flushed", "late"] {
                        let key = format!("{round} {part}");
                        let version = database.commit(one("t", &key, "v"), SHORT).await?;
                        confirmed.lock().unwrap().push((key, version));
                        if part == "flushed" {
                            database.flush(SHORT).await?;
                        }
                    }
                    let at = database.checkpoint().await?;
                    assert_eq!(at, database.snapshot().lsn());
                }
                anyhow::Ok(())
            };
            let ended = life.await.map_err(|error| format!("{error:#}"));
            let confirmed = confirmed.into_inner().unwrap();
            let what = format!("{dying:?} {request}");
            for is_trimmed in [false, true] {
                if is_trimmed {
                    let Some(&newest) = listed(backend.as_ref()).await.last() else {
                        break;
                    };
                    let flushed = stored(backend.as_ref(), newest).await.flushed;
                    trim(backend.as_ref(), 1..=flushed).await;
                }
                let database = open(Arc::clone(&backend)).await.unwrap();
                for (key, version) in &confirmed {
                    let row = database.snapshot().get("t", key).await.unwrap();
                    assert_eq!(row.map(|row| row.version), Some(*version), "{what} {key}");
                }
                // The next one goes on from there.
                database.commit(one("t", "next", "v"), WAIT).await.unwrap();
                assert!(database.flush(WAIT).await.unwrap(), "{what}");
                database.checkpoint().await.unwrap();
                let reopened = open(Arc::clone(&backend)).await.unwrap().snapshot();
                assert_eq!(read(&reopened, "t", "next").await.unwrap(), "v", "{what}");
            }
            if store.requests() < request {
                assert_eq!((ended, confirmed.len()), (Ok(()), 6), "{what}");
                break;
            }
        }
    }
}
