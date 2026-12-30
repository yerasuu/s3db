//! What tells a checkpoint that was altered from a sound one, and that storing it again replaces nothing else.
//! The clock is paused.

use crate::bucket::Memory;
use crate::checkpoint::{
    DAMAGES, damage, forged, has_all, key, listed, overwrite, stored, with_two_checkpoints, write_checkpoint,
};
use crate::commit::WAIT;
use crate::log::digested;
use crate::open::{create, open};
use crate::store::{Dying, Fault, Op, Store, put};
use s3db::cipher::SALT_LEN;
use s3db::db::{Database, NewDatabase, Options};
use s3db::{Backend, Cas, Cipher, CompressionStrategy, ErrorKind};
use std::sync::Arc;

pub async fn open_unencrypted(backend: &Arc<dyn Backend>) -> Database {
    let (backend, cipher) = (Arc::clone(backend), Arc::new(Cipher::disabled()));
    let new = NewDatabase::new(1000).with_retention(100);
    let database = Database::open_or_create(backend, cipher, "app/main", new, Options::default()).await;
    database.unwrap()
}

/// Without encryption any byte opens, and a change in a name or in a number leaves a checkpoint that breaks no rule.
/// Whoever opened the database from it would go on with a state that no record ever led to.
#[tokio::test(start_paused = true)]
async fn no_byte_of_an_unencrypted_checkpoint_changes_unseen() {
    let backend: Arc<dyn Backend> = Arc::new(Memory::default());
    let database = open_unencrypted(&backend).await;
    database.create_table("t", WAIT).await.unwrap();
    write_checkpoint(&database).await;
    let (sound, _) = backend.get(&key(7)).await.unwrap();
    assert!(sound.windows(9).any(|part| part == b"retention"), "it isn't encrypted");
    for at in 0..sound.len() {
        let mut altered = sound.clone();
        altered[at] ^= 1;
        overwrite(backend.as_ref(), &key(7), altered).await;
        // The log is whole, so it is passed over.
        let opened = open_unencrypted(&backend).await;
        has_all(&opened).await;
        let _ = backend.delete(&key(7)).await.unwrap();
        assert_eq!(opened.checkpoint().await.unwrap(), 7);
        let (again, _) = backend.get(&key(7)).await.unwrap();
        // All but the nonce, which is random, and the digest of the whole.
        let content = |body: &[u8]| body[24..body.len() - 32].to_vec();
        assert!(content(&again) == content(&sound), "byte {at}");
    }
}

/// Nobody commits for a while, so there is no other position to store one of.
#[tokio::test(start_paused = true)]
async fn a_damaged_checkpoint_of_the_last_position_is_stored_again() {
    for (what, change) in DAMAGES {
        for by_who_opens in [false, true] {
            let (_dir, backend, database) = with_two_checkpoints().await;
            assert_eq!(database.trim().await.unwrap(), 4);
            let sound = stored(backend.as_ref(), 8).await;
            damage(backend.as_ref(), 8, change).await;
            let database = match by_who_opens {
                true => open(Arc::clone(&backend)).await.unwrap(),
                false => database,
            };
            assert_eq!(database.checkpoint().await.unwrap(), 8, "{what}");
            assert_eq!(stored(backend.as_ref(), 8).await, sound, "{what}");
            assert_eq!(listed(backend.as_ref()).await, [7, 8]);
            assert_eq!(database.trim().await.unwrap(), 0, "{what}");
            // It is as good as it was: the other one isn't needed.
            let _ = backend.delete(&key(7)).await.unwrap();
            has_all(&open(backend).await.unwrap()).await;
        }
    }
}

/// What can't be read here may be sound for somebody else, and what can be is the only trace of what went wrong.
#[tokio::test(start_paused = true)]
async fn a_checkpoint_that_is_whole_is_never_replaced() {
    let (_dir, backend, database) = with_two_checkpoints().await;
    let sound = stored(backend.as_ref(), 8).await;
    let plain = rmp_serde::to_vec_named(&sound).unwrap();
    let other_key = Cipher::derive("another passphrase", &[7; SALT_LEN]).unwrap();
    let under_other_key = other_key.seal(&key(8), &plain, CompressionStrategy::None).unwrap();
    let mut other = sound.clone();
    other.keys_since += 1;
    let mut newer = sound.clone();
    newer.requires = 3;
    let (of_another_position, _) = backend.get(&key(7)).await.unwrap();
    for (what, body, kind) in [
        ("under another key", digested(under_other_key), ErrorKind::Corrupt),
        ("something else", forged(8, &other), ErrorKind::Corrupt),
        ("newer", forged(8, &newer), ErrorKind::Config),
        ("of another position", of_another_position, ErrorKind::Corrupt),
    ] {
        overwrite(backend.as_ref(), &key(8), body.clone()).await;
        let error = database.checkpoint().await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), kind, "{what}: {error:#}");
        assert!(backend.get(&key(8)).await.unwrap().0 == body, "{what}");

        // Nor if it gets there once the damaged one was seen.
        overwrite(backend.as_ref(), &key(8), b"junk".to_vec()).await;
        let store = Store::over(&backend);
        let through = open(store.clone()).await.unwrap();
        let (rival, theirs) = (Arc::clone(&backend), body.clone());
        store.next(Op::Put, &key(8), Fault::Conflict);
        let write = async move { overwrite(rival.as_ref(), &key(8), theirs).await };
        store.next(Op::Put, &key(8), Fault::After(Box::pin(write)));
        let error = through.checkpoint().await.unwrap_err();
        assert!(!store.has_faults(), "{what}");
        assert_eq!(ErrorKind::of(&error), kind, "{what}: {error:#}");
        assert!(backend.get(&key(8)).await.unwrap().0 == body, "{what}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_damaged_checkpoint_is_replaced_once_whatever_happens_to_the_requests() {
    type Make = fn() -> Fault;
    let faults: [(&str, Make); 5] = [
        ("lost before", || Fault::Fail),
        ("lost after", || Fault::LandThenFail),
        ("repeated by a proxy", || Fault::Twice),
        ("held back", || Fault::Strand),
        ("altered again", || Fault::AlterThenFail(|body| body[40] ^= 1)),
    ];
    for (what, fault) in faults {
        let (_dir, backend, _) = with_two_checkpoints().await;
        let sound = stored(backend.as_ref(), 8).await;
        overwrite(backend.as_ref(), &key(8), b"junk".to_vec()).await;
        let store = Store::over(&backend);
        let database = open(store.clone()).await.unwrap();
        // The first one is to create it.
        store.next(Op::Put, &key(8), Fault::Conflict);
        store.next(Op::Put, &key(8), fault());
        assert_eq!(database.checkpoint().await.unwrap(), 8, "{what}");
        assert!(!store.has_faults(), "{what}");
        if what == "held back" {
            assert_eq!(store.land_late().await, Cas::Conflict);
        }
        assert_eq!(stored(backend.as_ref(), 8).await, sound, "{what}");
    }

    // Several at once, and one that dies on the way.
    let (_dir, backend, database) = with_two_checkpoints().await;
    let sound = stored(backend.as_ref(), 8).await;
    overwrite(backend.as_ref(), &key(8), b"junk".to_vec()).await;
    let store = Store::over(&backend);
    let dying = open(store.clone()).await.unwrap();
    store.go_down(Dying::Refused);
    dying.checkpoint().await.unwrap_err();
    let other = open(Arc::clone(&backend)).await.unwrap();
    let (a, b) = tokio::join!(database.checkpoint(), other.checkpoint());
    assert_eq!((a.unwrap(), b.unwrap()), (8, 8));
    assert_eq!(stored(backend.as_ref(), 8).await, sound);
}

/// A handle that was left behind would store what the old one said.
#[tokio::test(start_paused = true)]
async fn a_damaged_checkpoint_of_the_database_that_came_after_is_not_replaced() {
    let (_dir, backend, old) = with_two_checkpoints().await;
    let destroyed =
        Database::destroy_leaving_nothing(Arc::clone(&backend), crate::store::cipher(), "app/main", old.id());
    destroyed.await.unwrap();
    let new = create(Arc::clone(&backend)).await.unwrap();
    assert_ne!(new.id(), old.id());
    put(backend.as_ref(), &key(8), b"junk").await;
    let error = old.checkpoint().await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");
    assert!(format!("{error:#}").contains("app/main/FORMAT"), "{error:#}");
    assert_eq!(backend.get(&key(8)).await.unwrap().0, b"junk");
}
