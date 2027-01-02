//! Trimming on a store that fails, and a process that dies on the way. The clock is paused.

use super::checkpoint::{
    PREFIX, another_checkpoint, has_all, key as checkpoint_key, listed, put_row, with_two_checkpoints,
};
use super::commit::{WAIT, one, read, with_table};
use super::flush::insert;
use super::large::large;
use super::log::{HEADER, key};
use super::open::open;
use super::outcomes::{assert_not_stored, hold};
use super::store::{Dying, Fault, Op, Store, objects};
use super::trim::{maintain, maintained, trimmed};
use s3db::{Backend, CacheConfig, CachedBackend, Cas, ErrorKind, RetryBackend};
use std::sync::{Arc, Mutex};
use std::time::Duration;

const SHORT: Duration = Duration::from_secs(5);

type Decorate = fn(Arc<dyn Backend>) -> Arc<dyn Backend>;

#[tokio::test(start_paused = true)]
async fn a_record_is_trimmed_once_whatever_happens_to_its_requests() {
    type Faults = fn() -> Vec<(Op, String, Fault)>;
    let cases: [(&str, Faults); 13] = [
        ("lost before", || vec![(Op::Put, key(2), Fault::Fail)]),
        ("lost after", || vec![(Op::Put, key(2), Fault::LandThenFail)]),
        ("repeated by a proxy", || vec![(Op::Put, key(2), Fault::Twice)]),
        ("lost, and the look too", || {
            vec![
                (Op::Get, key(2), Fault::Fail),
                (Op::Put, key(2), Fault::LandThenFail),
                (Op::Get, key(2), Fault::Fail),
            ]
        }),
        ("lost twice", || {
            vec![(Op::Put, key(2), Fault::Fail), (Op::Put, key(2), Fault::Fail)]
        }),
        ("turned down by another one under way", || {
            vec![(Op::Put, key(2), Fault::Conflict), (Op::Put, key(2), Fault::Conflict)]
        }),
        ("dropped, and then turned down", || {
            vec![(Op::Put, key(2), Fault::Fail), (Op::Put, key(2), Fault::Conflict)]
        }),
        ("held back", || vec![(Op::Put, key(2), Fault::Strand)]),
        ("the newest checkpoint is not read", || {
            vec![(Op::Get, checkpoint_key(10), Fault::Fail)]
        }),
        ("the one before it is not read", || {
            vec![(Op::Get, checkpoint_key(9), Fault::Fail)]
        }),
        ("nor its record", || vec![(Op::Get, key(9), Fault::Fail)]),
        ("the checkpoints are not listed", || {
            vec![(Op::List, PREFIX.to_string(), Fault::Fail)]
        }),
        ("the older one is not deleted", || {
            vec![
                (Op::Delete, checkpoint_key(7), Fault::Fail),
                (Op::Delete, checkpoint_key(7), Fault::LandThenFail),
            ]
        }),
    ];
    let decorators: [(&str, Decorate); 3] = [
        ("bare", |inner| inner),
        ("retried", |inner| {
            Arc::new(RetryBackend::new(inner, 2, Duration::from_millis(1)))
        }),
        ("cached", |inner| {
            Arc::new(CachedBackend::new(inner, CacheConfig::default()))
        }),
    ];
    for (name, decorate) in decorators {
        for (what, faults) in cases {
            let what = format!("{name}, {what}");
            let (_dir, backend, first) = super::checkpoint::with_checkpoint().await;
            put_row(&first, "more", "5").await;
            assert!(first.flush(WAIT).await.unwrap());
            assert_eq!(first.checkpoint().await.unwrap(), 9);
            assert_eq!(another_checkpoint(&first).await, 10);
            let store = Store::over(&backend);
            let database = open(decorate(store.clone())).await.unwrap();
            for (op, at, fault) in faults() {
                store.next(op, &at, fault);
            }
            assert_eq!(database.trim().await.unwrap(), 8, "{what}");
            assert!(!store.has_faults(), "{what}");
            assert_eq!(trimmed(backend.as_ref()).await, 8, "{what}");
            assert_eq!(listed(backend.as_ref()).await, [9, 10], "{what}");
            if what.ends_with("held back") {
                let before = objects(backend.as_ref()).await;
                assert_eq!(store.land_late().await, Cas::Conflict, "{what}");
                assert_eq!(objects(backend.as_ref()).await, before, "{what}");
            }
            for database in [&database, &open(backend).await.unwrap()] {
                has_all(database).await;
            }
        }
    }
}

/// It says that the record changed and it is the same, so nothing was replaced.
#[tokio::test(start_paused = true)]
async fn a_store_that_only_answers_conflict_is_given_up_on() {
    let (_dir, backend, _) = with_two_checkpoints().await;
    let store = Store::over(&backend);
    let database = open(store.clone()).await.unwrap();
    for _ in 0..8 {
        store.next(Op::Put, &key(2), Fault::Conflict);
    }
    let error = database.trim().await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Unconfirmed, "{error:#}");
    assert!(!store.has_faults());
    database.trim().await.unwrap();
    assert_eq!(trimmed(backend.as_ref()).await, 4);
    has_all(&open(backend).await.unwrap()).await;
}

/// It arrives with nobody waiting for it, and the record is still as needless as it was.
#[tokio::test(start_paused = true)]
async fn a_request_to_trim_that_arrives_late_does_no_harm() {
    let (_dir, backend, _) = with_two_checkpoints().await;
    let store = Store::over(&backend);
    let database = open(store.clone()).await.unwrap();
    store.next(Op::Put, &key(3), Fault::Strand);
    let stopped = store.clone();
    let stop = async move { stopped.go_down(Dying::Before) };
    store.next(Op::Get, &key(3), Fault::After(Box::pin(std::future::ready(()))));
    store.next(Op::Get, &key(3), Fault::After(Box::pin(stop)));
    let error = database.trim().await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Unconfirmed, "{error:#}");
    let other = open(Arc::clone(&backend)).await.unwrap();
    put_row(&other, "more", "5").await;
    assert_eq!(store.land_late().await, Cas::Ok);
    assert!(backend.get(&key(3)).await.unwrap().0.starts_with(HEADER));
    has_all(&open(Arc::clone(&backend)).await.unwrap()).await;
    maintain(&other).await;
    assert_eq!(trimmed(backend.as_ref()).await, 9);
    has_all(&open(backend).await.unwrap()).await;
}

#[tokio::test(start_paused = true)]
async fn a_store_that_does_not_take_it_leaves_no_error_behind() {
    let (_dir, backend, _) = with_two_checkpoints().await;
    let store = Store::over(&backend);
    let database = open(store.clone()).await.unwrap();
    for (how, expected) in [
        (Dying::Before, ErrorKind::Unconfirmed),
        (Dying::Refused, ErrorKind::Refused),
    ] {
        store.go_down(how);
        let error = database.trim().await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), expected, "{error:#}");
        store.come_back();
    }
    store.next(Op::Put, &key(1), Fault::Refuse);
    let error = database.trim().await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Refused, "{error:#}");
    has_all(&open(Arc::clone(&backend)).await.unwrap()).await;
    database.trim().await.unwrap();
    assert_eq!(trimmed(backend.as_ref()).await, 4);
}

/// Its position was somebody else's, so it was never stored, and nothing is on its way.
#[tokio::test(start_paused = true)]
async fn a_commit_that_can_not_find_the_checkpoint_is_not_in_doubt() {
    let (_dir, backend, _) = with_table().await;
    let store = Store::over(&backend);
    let database = open(store.clone()).await.unwrap();
    store.next(Op::Put, &key(2), maintained(&backend, &[("k", "v")]));
    for _ in 0..8 {
        store.next(Op::List, PREFIX, Fault::Fail);
    }
    let (first, second) = tokio::join!(
        database.commit(one("t", "first", "x"), WAIT),
        database.commit(one("t", "second", "x"), WAIT),
    );
    assert_not_stored(first, ErrorKind::Unavailable);
    // The store is back by then.
    assert_eq!(second.unwrap().lsn(), 5);

    // Whoever leaves meanwhile knows as much.
    let behind = open(Arc::clone(&backend)).await.unwrap();
    let store = Store::over(&backend);
    let database = open(store.clone()).await.unwrap();
    store.next(Op::Put, &key(6), maintained(&backend, &[("k", "w")]));
    let (_release, held) = hold();
    store.next(Op::List, PREFIX, held);
    let (first, second) = tokio::join!(
        database.commit(one("t", "first", "x"), SHORT),
        database.commit(one("t", "second", "y"), WAIT),
    );
    assert_not_stored(first, ErrorKind::Unavailable);
    second.unwrap();

    // For good, and for all that wait.
    let store = Store::over(&backend);
    drop(behind);
    let database = open(store.clone()).await.unwrap();
    let next = database.snapshot().lsn() + 1;
    store.next(Op::Put, &key(next), maintained(&backend, &[("k", "z")]));
    store.next(Op::List, PREFIX, Fault::Refuse);
    let (first, second) = tokio::join!(
        database.commit(one("t", "third", "x"), WAIT),
        database.commit(insert("fourth", "y"), WAIT),
    );
    assert_not_stored(first, ErrorKind::Refused);
    assert_not_stored(second, ErrorKind::Refused);
    put_row(&database, "last", "x").await;
    let snapshot = open(backend).await.unwrap().snapshot();
    for (row, value) in [
        ("first", None),
        ("third", None),
        ("fourth", None),
        ("second", Some("y")),
        ("k", Some("z")),
        ("last", Some("x")),
    ] {
        assert_eq!(read(&snapshot, "t", row).await.as_deref(), value, "{row}");
    }
}

/// Whatever request it dies at, what it was told is stored is there, and the next one ends the work.
#[tokio::test(start_paused = true)]
async fn a_process_that_dies_trimming_loses_nothing() {
    for dying in [Dying::Before, Dying::After, Dying::Refused] {
        for request in 1.. {
            let (_dir, backend, _) = with_table().await;
            let store = Store::over(&backend);
            store.die_at(request, dying);
            let confirmed = Mutex::new(Vec::new());
            let life = async {
                for round in 0..3_u32 {
                    let database = open(store.clone()).await?;
                    for part in ["flushed", "late"] {
                        let row = format!("{round} {part}");
                        // One of each is in an object of its own, before and after what is flushed.
                        let batch = match (round == 1) == (part == "flushed") {
                            true => large(&row, "v"),
                            false => one("t", &row, "v"),
                        };
                        let version = database.commit(batch, SHORT).await?;
                        confirmed.lock().unwrap().push((row, version));
                        if part == "flushed" {
                            database.flush(SHORT).await?;
                        }
                    }
                    database.checkpoint().await?;
                    let trimmed = database.trim().await?;
                    // The first time there is no checkpoint but one.
                    assert_eq!(trimmed > 0, round > 0);
                }
                anyhow::Ok(())
            };
            let ended = life.await.map_err(|error| format!("{error:#}"));
            let confirmed = confirmed.into_inner().unwrap();
            let what = format!("{dying:?} {request}");
            let database = open(Arc::clone(&backend)).await.unwrap();
            for is_trimmed in [false, true] {
                if is_trimmed {
                    maintain(&database).await;
                    assert_eq!(listed(backend.as_ref()).await.len(), 2, "{what}");
                    trimmed(backend.as_ref()).await;
                }
                let opened = open(Arc::clone(&backend)).await.unwrap();
                for (row, version) in &confirmed {
                    let row = opened.snapshot().get("t", row).await.unwrap();
                    assert_eq!(row.map(|row| row.version), Some(*version), "{what}");
                }
                put_row(&opened, "next", "v").await;
                put_row(&database, "next", "w").await;
            }
            if store.requests() < request {
                assert_eq!((ended, confirmed.len()), (Ok(()), 6), "{what}");
                break;
            }
        }
    }
}
