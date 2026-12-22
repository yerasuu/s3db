use crate::faulty::{Fault, Faulty, Op};
use s3db::{Cas, Cipher, Collection, PurgeState, Tombstone};
use std::sync::Arc;

const USERS: Collection = Collection::new("users");
const ENTRY: &str = "users/a.json";
const TOMBSTONE: &str = "users/.deleted/a.json";

async fn write(backend: &Faulty, cipher: &Cipher, value: u32) {
    let (_, etag) = USERS.get::<u32>(backend, cipher, "a").await.unwrap();
    let cas = USERS.put(backend, cipher, "a", &value, etag.as_deref()).await.unwrap();
    assert_eq!(cas, Cas::Ok);
}

async fn value(backend: &Faulty, cipher: &Cipher) -> Option<u32> {
    USERS.get(backend, cipher, "a").await.unwrap().0
}

async fn tombstone(backend: &Faulty, cipher: &Cipher) -> Option<Tombstone> {
    let mut all = USERS.list_tombstones(backend, cipher).await.unwrap();
    all.pop().map(|(_, tombstone)| tombstone)
}

fn update_to(backend: &Arc<Faulty>, cipher: &Arc<Cipher>, new: u32) -> Fault {
    let (backend, cipher) = (Arc::clone(backend), Arc::clone(cipher));
    Fault::After(Box::pin(async move { write(&backend, &cipher, new).await }))
}

#[tokio::test]
async fn an_update_racing_the_delete_is_archived_before_it_goes() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    // Before the tombstone and right before the delete itself.
    for op_and_key in [(Op::Put, TOMBSTONE), (Op::DeleteCas, ENTRY)] {
        write(&backend, &cipher, 1).await;
        backend.next(op_and_key.0, op_and_key.1, update_to(&backend, &cipher, 2));

        USERS.delete(backend.as_ref(), &cipher, "a").await.unwrap();
        assert_eq!(value(&backend, &cipher).await, None);
        assert_eq!(
            tombstone(&backend, &cipher).await.unwrap().purge_state,
            PurgeState::Purged
        );

        USERS.restore::<u32>(backend.as_ref(), &cipher, "a").await.unwrap();
        assert_eq!(value(&backend, &cipher).await, Some(2), "{op_and_key:?}");
    }
}

#[tokio::test]
async fn a_delete_that_recorded_nothing_is_an_error() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    write(&backend, &cipher, 1).await;

    for op in [Op::Put, Op::Get] {
        backend.next(op, TOMBSTONE, Fault::Fail);
        assert!(USERS.delete(backend.as_ref(), &cipher, "a").await.is_err(), "{op:?}");
        assert_eq!(value(&backend, &cipher).await, Some(1), "{op:?}");
        assert_eq!(tombstone(&backend, &cipher).await, None, "{op:?}");
    }
}

#[tokio::test]
async fn deleting_twice_keeps_the_entry_restorable() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    write(&backend, &cipher, 5).await;

    USERS.delete(backend.as_ref(), &cipher, "a").await.unwrap();
    USERS.delete(backend.as_ref(), &cipher, "a").await.unwrap();

    USERS.restore::<u32>(backend.as_ref(), &cipher, "a").await.unwrap();
    assert_eq!(value(&backend, &cipher).await, Some(5));
}

/// The first delete landed but its reply didn't, so its tombstone is still
/// `Pending` when the caller tries again.
#[tokio::test]
async fn deleting_again_settles_an_unconfirmed_delete() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    write(&backend, &cipher, 5).await;

    backend.next(Op::DeleteCas, ENTRY, Fault::LandThenFail);
    USERS.delete(backend.as_ref(), &cipher, "a").await.unwrap();
    assert_eq!(
        tombstone(&backend, &cipher).await.unwrap().purge_state,
        PurgeState::Pending
    );

    USERS.delete(backend.as_ref(), &cipher, "a").await.unwrap();
    assert_eq!(
        tombstone(&backend, &cipher).await.unwrap().purge_state,
        PurgeState::Purged
    );
    USERS.restore::<u32>(backend.as_ref(), &cipher, "a").await.unwrap();
    assert_eq!(value(&backend, &cipher).await, Some(5));
}
