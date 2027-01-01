//! That a trimmed database gets two good checkpoints back with nobody committing to it. The clock is paused.

use super::bucket::Memory;
use super::checkpoint::{
    DAMAGES, another_checkpoint, damage, forged, has_all, key, listed, overwrite, stored, with_two_checkpoints,
    write_checkpoint,
};
use super::commit::WAIT;
use super::damaged_checkpoints::open_unencrypted;
use super::log::{Edit, digested, key as log_key, records};
use super::open::open;
use super::store::{Dying, Fault, Op, Store, objects};
use s3db::cipher::SALT_LEN;
use s3db::db::{Database, Unknown};
use s3db::{Backend, Cipher, CompressionStrategy, ErrorKind};
use std::sync::Arc;

/// Checkpoints 7 and 8, with the log trimmed up to where both have the rows flushed.
async fn trimmed() -> (tempfile::TempDir, Arc<dyn Backend>, Database) {
    let (dir, backend, database) = with_two_checkpoints().await;
    assert_eq!(database.trim().await.unwrap(), 4);
    (dir, backend, database)
}

/// The only way was to wait for a commit, and until then losing the other one was losing the database.
#[tokio::test(start_paused = true)]
async fn an_idle_database_gets_its_second_checkpoint_back() {
    for (what, change) in DAMAGES {
        for by_who_opens in [false, true] {
            let (_dir, backend, database) = trimmed().await;
            damage(backend.as_ref(), 7, change).await;
            let (left, _) = backend.get(&key(7)).await.unwrap();
            let sound = backend.get(&key(8)).await.unwrap();
            let database = match by_who_opens {
                true => open(Arc::clone(&backend)).await.unwrap(),
                false => database,
            };
            assert_eq!(database.checkpoint().await.unwrap(), 9, "{what}");
            let last = records(backend.as_ref()).await.pop().unwrap();
            assert_eq!(
                (last.lsn, last.txns.len(), last.edits),
                (9, 0, vec![Edit::Noop]),
                "{what}"
            );
            // Neither of the others was touched.
            assert_eq!(backend.get(&key(7)).await.unwrap().0, left, "{what}");
            assert_eq!(backend.get(&key(8)).await.unwrap(), sound, "{what}");

            // Either of the two is enough now.
            for lost in [8, 9] {
                let (body, _) = backend.get(&key(lost)).await.unwrap();
                damage(backend.as_ref(), lost, |_| Some(b"junk".to_vec())).await;
                has_all(&open(Arc::clone(&backend)).await.unwrap()).await;
                overwrite(backend.as_ref(), &key(lost), body).await;
            }
            // And the damaged one goes.
            assert_eq!(database.trim().await.unwrap(), 0, "{what}");
            assert_eq!(listed(backend.as_ref()).await, [8, 9], "{what}");
            has_all(&open(backend).await.unwrap()).await;
        }
    }
}

/// Or each round of maintenance of a database that nobody writes to would leave it with one more record.
#[tokio::test(start_paused = true)]
async fn maintaining_an_idle_database_writes_nothing() {
    let (_dir, backend, database) = trimmed().await;
    damage(backend.as_ref(), 7, |_| None).await;
    // With what the repair wrote there is something to flush, once.
    let maintain = async || {
        database.flush(WAIT).await.unwrap();
        database.checkpoint().await.unwrap();
        database.trim().await.unwrap();
    };
    for _ in 0..3 {
        maintain().await;
    }
    let before = objects(backend.as_ref()).await;
    for _ in 0..3 {
        maintain().await;
        open(Arc::clone(&backend)).await.unwrap().checkpoint().await.unwrap();
    }
    assert_eq!(objects(backend.as_ref()).await, before);
}

/// With the whole log there is no need for a second one.
#[tokio::test(start_paused = true)]
async fn a_log_that_is_whole_is_left_as_it_is() {
    let (_dir, backend, database) = with_two_checkpoints().await;
    damage(backend.as_ref(), 7, |_| Some(b"junk".to_vec())).await;
    let before = objects(backend.as_ref()).await;
    assert_eq!(database.checkpoint().await.unwrap(), 8);
    assert_eq!(objects(backend.as_ref()).await, before);
}

/// Both of them, and what is found last is what is put right first.
#[tokio::test(start_paused = true)]
async fn a_newest_one_that_is_damaged_too_is_stored_again_before() {
    let (_dir, backend, database) = trimmed().await;
    let sound = stored(backend.as_ref(), 8).await;
    for lsn in [7, 8] {
        damage(backend.as_ref(), lsn, |_| Some(b"junk".to_vec())).await;
    }
    assert_eq!(database.checkpoint().await.unwrap(), 9);
    assert_eq!(stored(backend.as_ref(), 8).await, sound);
    has_all(&open(backend).await.unwrap()).await;
}

/// It can't be told here whether it is any good, so it stays, and doesn't count unless whoever wrote it is newer.
#[tokio::test(start_paused = true)]
async fn an_older_one_that_can_not_be_read_here_is_left_as_it_is() {
    let (_dir, backend, database) = trimmed().await;
    let sound = stored(backend.as_ref(), 7).await;
    let mut newer = sound.clone();
    newer.requires = 3;
    overwrite(backend.as_ref(), &key(7), forged(7, &newer)).await;
    let before = objects(backend.as_ref()).await;
    assert_eq!(database.checkpoint().await.unwrap(), 8);
    assert_eq!(objects(backend.as_ref()).await, before);

    let other_key = Cipher::derive("another passphrase", &[7; SALT_LEN]).unwrap();
    let plain = rmp_serde::to_vec_named(&sound).unwrap();
    let sealed = other_key.seal(&key(7), &plain, CompressionStrategy::None).unwrap();
    let body = digested(sealed);
    overwrite(backend.as_ref(), &key(7), body.clone()).await;
    assert_eq!(database.checkpoint().await.unwrap(), 9);
    assert!(backend.get(&key(7)).await.unwrap().0 == body);
}

/// Sound as it is, but the records that it needs were trimmed going by later ones.
#[tokio::test(start_paused = true)]
async fn one_that_needs_what_was_trimmed_does_not_count() {
    let (_dir, backend, database) = with_two_checkpoints().await;
    let (old, _) = backend.get(&key(7)).await.unwrap();
    for _ in 0..2 {
        assert!(database.flush(WAIT).await.unwrap());
        another_checkpoint(&database).await;
    }
    assert!(database.trim().await.unwrap() > 4);
    let [older, newest] = listed(backend.as_ref()).await[..] else {
        panic!("there have to be two");
    };
    damage(backend.as_ref(), older, |_| None).await;
    super::store::put(backend.as_ref(), &key(7), &old).await;
    assert_eq!(database.checkpoint().await.unwrap(), newest + 1);
    let _ = backend.delete(&key(newest)).await.unwrap();
    has_all(&open(backend).await.unwrap()).await;
}

#[tokio::test(start_paused = true)]
async fn several_that_repair_at_once_leave_two_good_ones() {
    let (_dir, backend, database) = trimmed().await;
    damage(backend.as_ref(), 7, |_| Some(b"junk".to_vec())).await;
    let others = [
        open(Arc::clone(&backend)).await.unwrap(),
        open(Arc::clone(&backend)).await.unwrap(),
    ];
    let (a, b, c) = tokio::join!(database.checkpoint(), others[0].checkpoint(), others[1].checkpoint());
    for lsn in [a.unwrap(), b.unwrap(), c.unwrap()] {
        assert!(lsn >= 9);
        stored(backend.as_ref(), lsn).await;
    }
    let _ = backend.delete(&key(8)).await.unwrap();
    has_all(&open(backend).await.unwrap()).await;
}

/// Without encryption nothing but the digest tells that it is damaged.
#[tokio::test(start_paused = true)]
async fn it_is_the_same_without_encryption() {
    let backend: Arc<dyn Backend> = Arc::new(Memory::default());
    let database = open_unencrypted(&backend).await;
    database.create_table("t", WAIT).await.unwrap();
    write_checkpoint(&database).await;
    assert_eq!(another_checkpoint(&database).await, 8);
    assert_eq!(database.trim().await.unwrap(), 4);
    let altered = |sound: &[u8]| {
        let mut body = sound.to_vec();
        body[60] ^= 1;
        Some(body)
    };
    damage(backend.as_ref(), 7, altered).await;
    assert_eq!(database.checkpoint().await.unwrap(), 9);
    let _ = backend.delete(&key(8)).await.unwrap();
    has_all(&open_unencrypted(&backend).await).await;
}

#[tokio::test(start_paused = true)]
async fn requests_that_fail_leave_it_to_the_next_call() {
    let make: [fn() -> Fault; 3] = [|| Fault::Fail, || Fault::LandThenFail, || Fault::Twice];
    for at in [log_key(9), key(9)] {
        for fault in make {
            let (_dir, backend, _) = trimmed().await;
            damage(backend.as_ref(), 7, |_| Some(b"junk".to_vec())).await;
            let store = Store::over(&backend);
            let database = open(store.clone()).await.unwrap();
            store.next(Op::Put, &at, fault());
            assert_eq!(database.checkpoint().await.unwrap(), 9, "{at}");
            assert!(!store.has_faults(), "{at}");
        }
        let (_dir, backend, _) = trimmed().await;
        damage(backend.as_ref(), 7, |_| Some(b"junk".to_vec())).await;
        let store = Store::over(&backend);
        let database = open(store.clone()).await.unwrap();
        store.next(Op::Put, &at, Fault::Refuse);
        let error = database.checkpoint().await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Refused, "{at}: {error:#}");
        assert_eq!(database.checkpoint().await.unwrap(), 9, "{at}");
        has_all(&open(backend).await.unwrap()).await;
    }
}

/// Wherever it dies the database is as good as it was, and another call ends the work.
#[tokio::test(start_paused = true)]
async fn a_process_that_dies_repairing_does_no_harm() {
    for dying in [Dying::Before, Dying::After, Dying::Refused] {
        for request in 1.. {
            let (_dir, backend, _) = trimmed().await;
            damage(backend.as_ref(), 7, |_| Some(b"junk".to_vec())).await;
            let store = Store::over(&backend);
            let database = open(store.clone()).await.unwrap();
            let opened = store.requests();
            store.die_at(opened + request, dying);
            let result = database.checkpoint().await;
            if let Err(error) = &result {
                assert!(error.downcast_ref::<Unknown>().is_none(), "{error:#}");
                let kind = ErrorKind::of(error);
                assert!(matches!(kind, ErrorKind::Unconfirmed | ErrorKind::Refused), "{error:#}");
            }
            let other = open(Arc::clone(&backend)).await.unwrap();
            has_all(&other).await;
            let lsn = other.checkpoint().await.unwrap();
            assert_eq!(lsn, 9, "{dying:?} {request}");
            let _ = backend.delete(&key(8)).await.unwrap();
            has_all(&open(backend).await.unwrap()).await;
            if result.is_ok() {
                assert!(request > 5, "it died too late to say anything");
                break;
            }
        }
    }
}
