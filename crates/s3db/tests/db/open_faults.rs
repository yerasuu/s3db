//! Creating and opening a database on a store that fails, and a process that dies on the
//! way. The clock is paused, so that the waits between attempts take no time.

use super::open::{create, id, open, stored_id};
use super::store::{Dying, Fault, Op, Store, objects, put, redb};
use s3db::ErrorKind;
use std::sync::Arc;

const FORMAT: &str = "app/main/FORMAT";
const FIRST_RECORD: &str = "app/main/log/0000000000000000/0001";

#[tokio::test(start_paused = true)]
async fn a_creation_whose_reply_is_lost_is_found() {
    let dir = tempfile::tempdir().unwrap();
    let backend = redb(dir.path());
    let store = Store::over(&backend);
    store.next(Op::Put, FORMAT, Fault::LandThenFail);
    let created = create(store.clone()).await.unwrap();
    assert!(!store.has_faults());
    assert_eq!(id(&created), stored_id(backend.as_ref()).await);
    assert_eq!(objects(backend.as_ref()).await.len(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_request_that_fails_once_is_repeated() {
    for (op, key) in [
        (Op::Get, FORMAT),
        (Op::Get, FIRST_RECORD),
        (Op::List, "app/main/ckpt/"),
        (Op::List, "app/main/log/"),
        (Op::List, "app/main/sst/"),
        (Op::Get, "app"),
        (Op::Get, "app/main"),
        (Op::Put, FORMAT),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let backend = redb(dir.path());
        let store = Store::over(&backend);
        store.next(op, key, Fault::Fail);
        let created = create(store.clone()).await.unwrap();
        assert!(!store.has_faults(), "{op:?} {key}");
        assert_eq!(id(&created), stored_id(backend.as_ref()).await);
    }

    let dir = tempfile::tempdir().unwrap();
    let backend = redb(dir.path());
    let created = create(Arc::clone(&backend)).await.unwrap();
    let store = Store::over(&backend);
    store.next(Op::Get, FORMAT, Fault::Fail);
    assert_eq!(id(&open(store).await.unwrap()), id(&created));
}

#[tokio::test(start_paused = true)]
async fn a_refusal_ends_it_at_once() {
    for (op, key) in [
        (Op::Get, FORMAT),
        (Op::Get, FIRST_RECORD),
        (Op::List, "app/main/ckpt/"),
        (Op::List, "app/main/log/"),
        (Op::List, "app/main/sst/"),
        (Op::Get, "app"),
        (Op::Put, FORMAT),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let backend = redb(dir.path());
        let store = Store::over(&backend);
        store.next(op, key, Fault::Refuse);
        let error = create(store.clone()).await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Refused, "{op:?} {key}: {error:#}");
        assert!(!store.has_faults());
        assert!(objects(backend.as_ref()).await.is_empty(), "{op:?} {key}");
    }
}

/// `Refused` says that nothing was written, and the first write may have been.
#[tokio::test(start_paused = true)]
async fn a_refusal_after_an_unanswered_creation_leaves_it_in_doubt() {
    for fault in [Fault::Fail, Fault::LandThenFail] {
        let dir = tempfile::tempdir().unwrap();
        let backend = redb(dir.path());
        let store = Store::over(&backend);
        store.next(Op::Put, FORMAT, fault);
        let (first, revoked) = (store.clone(), Fault::Refuse);
        // Given only now, or it would be the first read that is refused.
        store.next(
            Op::Get,
            "app/main",
            Fault::After(Box::pin(async move { first.next(Op::Get, FORMAT, revoked) })),
        );
        let error = create(store.clone()).await.unwrap_err();
        assert!(!store.has_faults());
        assert_eq!(ErrorKind::of(&error), ErrorKind::Unconfirmed, "{error:#}");
        assert!(!s3db::backend::is_permanent(&error), "{error:#}");
    }

    // It landed and was found, and then the log can't be read.
    let dir = tempfile::tempdir().unwrap();
    let backend = redb(dir.path());
    let store = Store::over(&backend);
    store.next(Op::Put, FORMAT, Fault::LandThenFail);
    let (first, revoked) = (store.clone(), Fault::Refuse);
    // The first read of that record is the one before creating.
    let later = async move { first.next(Op::Get, FIRST_RECORD, revoked) };
    store.next(Op::Get, FIRST_RECORD, Fault::After(Box::pin(later)));
    let error = create(store.clone()).await.unwrap_err();
    assert!(!store.has_faults());
    assert_eq!(ErrorKind::of(&error), ErrorKind::Unconfirmed, "{error:#}");
    assert!(!s3db::backend::is_permanent(&error), "{error:#}");

    // An object above the root is a refusal of this crate's, no less.
    let dir = tempfile::tempdir().unwrap();
    let backend = redb(dir.path());
    let store = Store::over(&backend);
    store.next(Op::Put, FORMAT, Fault::Fail);
    let other = Arc::clone(&backend);
    let above = async move { put(other.as_ref(), "app", b"").await };
    store.next(Op::Get, "app/main", Fault::After(Box::pin(above)));
    let error = create(store).await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Unconfirmed, "{error:#}");
}

#[tokio::test(start_paused = true)]
async fn a_store_that_never_answers_is_given_up_on() {
    let dir = tempfile::tempdir().unwrap();
    let backend = redb(dir.path());
    let store = Store::over(&backend);
    store.die_at(1, Dying::Before);
    for opened in [create(store.clone()).await, open(store.clone()).await] {
        let error = opened.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Unconfirmed, "{error:#}");
    }
    assert_eq!(store.requests(), 16, "8 attempts each");
}

/// Whatever request it dies at, whoever comes next finds either no database or a whole one.
#[tokio::test(start_paused = true)]
async fn a_process_that_dies_creating_leaves_no_half_database() {
    for dying in [Dying::Before, Dying::After] {
        let mut left_one = 0;
        for request in 1.. {
            let dir = tempfile::tempdir().unwrap();
            let backend = redb(dir.path());
            let store = Store::over(&backend);
            store.die_at(request, dying);
            match create(store.clone()).await {
                Err(error) => {
                    assert_eq!(
                        ErrorKind::of(&error),
                        ErrorKind::Unconfirmed,
                        "{dying:?} {request}: {error:#}"
                    );
                }
                Ok(_) => {
                    assert!(store.requests() < request, "{dying:?} {request}");
                    // Reading `FORMAT` and the first record, listing the checkpoints, the records
                    // and the SSTs, reading the two keys above it, and writing it.
                    assert_eq!(request, 9);
                    break;
                }
            }

            let left = objects(backend.as_ref()).await;
            let opened = open(Arc::clone(&backend)).await;
            if left.is_empty() {
                assert_eq!(ErrorKind::of(&opened.unwrap_err()), ErrorKind::NotFound);
            } else {
                left_one += 1;
                assert_eq!(left.len(), 1, "{dying:?} {request}");
                assert_eq!(id(&opened.unwrap()), stored_id(backend.as_ref()).await);
            }
            let found = (!left.is_empty()).then_some(&left);
            let next = create(Arc::clone(&backend)).await.unwrap();
            assert_eq!(id(&next), stored_id(backend.as_ref()).await);
            if let Some(found) = found {
                assert_eq!(&objects(backend.as_ref()).await, found, "the one that was left is used");
            }
            backend.get(FORMAT).await.unwrap().1.unwrap();
        }
        assert_eq!(left_one > 0, matches!(dying, Dying::After), "{dying:?}");
    }
}
