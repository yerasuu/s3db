use super::faulty::{Fault, Faulty, Op};
use s3db::ErrorKind;
use s3db::cipher::SALT_LEN;
use s3db::gc::sweep;
use s3db::ttl::{expire_due, set_expiry};
use s3db::{Backend, Cas, Cipher, Collection, ExpiryConfig, GcConfig, PurgeState, Tombstone};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const USERS: Collection = Collection::new("users");
const ENTRY: &str = "users/a.json";
const TOMBSTONE: &str = "users/.deleted/.by-hash/*";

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

    for op in [Op::Put, Op::List] {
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
    assert!(USERS.delete(backend.as_ref(), &cipher, "a").await.is_err());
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

/// The entry went, but no request after that could settle its tombstone.
#[tokio::test]
async fn a_delete_whose_tombstone_stays_owed_says_so() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    for archived in [true, false] {
        write(&backend, &cipher, 5).await;
        // The write of the `Pending` tombstone goes through, its settling doesn't.
        backend.next(Op::Put, TOMBSTONE, Fault::After(Box::pin(async {})));
        backend.next(Op::Put, TOMBSTONE, Fault::Fail);
        let deleted = if archived {
            USERS.delete(backend.as_ref(), &cipher, "a").await
        } else {
            USERS.delete_without_archive(backend.as_ref(), &cipher, "a").await
        };
        assert_eq!(deleted.unwrap(), PurgeState::Pending);
        assert!(!backend.has_faults());
        assert_eq!(value(&backend, &cipher).await, None);
        assert_eq!(
            tombstone(&backend, &cipher).await.unwrap().purge_state,
            PurgeState::Pending
        );

        let again = USERS.delete(backend.as_ref(), &cipher, "a").await;
        assert_eq!(again.unwrap(), PurgeState::Purged);
    }
}

/// It answered `Ok(())` as if nothing were owed any more.
#[tokio::test]
async fn a_repeated_delete_that_settles_nothing_says_so() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    write(&backend, &cipher, 5).await;
    backend.next(Op::DeleteCas, ENTRY, Fault::LandThenFail);
    assert!(USERS.delete(backend.as_ref(), &cipher, "a").await.is_err());

    backend.next(Op::DeleteCas, ENTRY, Fault::Fail);
    let again = USERS.delete(backend.as_ref(), &cipher, "a").await;
    assert_eq!(again.unwrap(), PurgeState::Pending);
    let last = USERS.delete(backend.as_ref(), &cipher, "a").await;
    assert_eq!(last.unwrap(), PurgeState::Purged);
}

/// Deleting on would leave a tombstone with nothing behind it.
#[tokio::test]
async fn an_entry_that_cannot_be_archived_is_not_deleted() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    write(&backend, &cipher, 1).await;
    let etag = backend.get(ENTRY).await.unwrap().1.unwrap();

    backend.next(Op::Put, &format!("users/.history/a/{etag}.json"), Fault::Fail);
    assert!(USERS.delete(backend.as_ref(), &cipher, "a").await.is_err());
    assert_eq!(value(&backend, &cipher).await, Some(1));
    assert_eq!(tombstone(&backend, &cipher).await, None);

    USERS.delete(backend.as_ref(), &cipher, "a").await.unwrap();
    USERS.restore::<u32>(backend.as_ref(), &cipher, "a").await.unwrap();
    assert_eq!(value(&backend, &cipher).await, Some(1));
}

#[tokio::test]
async fn a_soft_expiry_that_cannot_archive_keeps_the_entry() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    write(&backend, &cipher, 1).await;
    set_expiry(
        backend.as_ref(),
        &cipher,
        &USERS,
        "a",
        UNIX_EPOCH + Duration::from_secs(1),
    )
    .await
    .unwrap();
    let etag = backend.get(ENTRY).await.unwrap().1.unwrap();
    let soft = {
        let mut built = ExpiryConfig::default();
        built.soft = true;
        built
    };

    backend.next(Op::Put, &format!("users/.history/a/{etag}.json"), Fault::Fail);
    let now = SystemTime::now();
    let report = expire_due(backend.as_ref(), &cipher, &USERS, now, &soft).await.unwrap();
    assert_eq!((report.expired, report.failures.total()), (0, 1));
    assert_eq!(value(&backend, &cipher).await, Some(1));

    // The next sweep finishes it.
    let report = expire_due(backend.as_ref(), &cipher, &USERS, now, &soft).await.unwrap();
    assert_eq!((report.expired, report.failures.total()), (1, 0));
    assert_eq!(value(&backend, &cipher).await, None);
    USERS.restore::<u32>(backend.as_ref(), &cipher, "a").await.unwrap();
}

#[tokio::test]
async fn an_entry_that_does_not_open_is_only_deleted_when_asked_to() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let other = Cipher::derive("another passphrase", &[1u8; SALT_LEN]).unwrap();
    write(&backend, &other, 1).await;

    let err = USERS.delete(backend.as_ref(), &cipher, "a").await.unwrap_err();
    assert!(format!("{err:#}").contains("delete_without_archive"), "{err:#}");
    assert_eq!(value(&backend, &other).await, Some(1));
    assert_eq!(tombstone(&backend, &cipher).await, None);

    USERS
        .delete_without_archive(backend.as_ref(), &cipher, "a")
        .await
        .unwrap();
    assert_eq!(backend.get(ENTRY).await.unwrap().1, None);
    let tombstone = tombstone(&backend, &cipher).await.unwrap();
    assert_eq!(tombstone.purge_state, PurgeState::Purged);
    assert_eq!(tombstone.restore_etag, None);
    assert!(USERS.restore::<u32>(backend.as_ref(), &cipher, "a").await.is_err());
}

/// A sweep can't finish this one later: its tombstone names no version.
#[tokio::test]
async fn an_unconfirmed_delete_without_archive_is_an_error() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    write(&backend, &cipher, 1).await;

    backend.next(Op::DeleteCas, ENTRY, Fault::Fail);
    let deleted = USERS.delete_without_archive(backend.as_ref(), &cipher, "a").await;
    assert!(deleted.is_err());

    USERS
        .delete_without_archive(backend.as_ref(), &cipher, "a")
        .await
        .unwrap();
    assert_eq!(value(&backend, &cipher).await, None);
}

/// The entry is still the very version the tombstone names. Restoring has to
/// write it again: a purge still under way deletes by etag, and must not find
/// the one it is looking for.
#[tokio::test]
async fn restore_calls_off_a_delete_that_never_landed() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    write(&backend, &cipher, 1).await;
    backend.next(Op::DeleteCas, ENTRY, Fault::Fail);
    assert!(USERS.delete(backend.as_ref(), &cipher, "a").await.is_err());
    let purging = tombstone(&backend, &cipher).await.unwrap().restore_etag.unwrap();

    USERS.restore::<u32>(backend.as_ref(), &cipher, "a").await.unwrap();
    assert_eq!(backend.delete_cas(ENTRY, &purging).await.unwrap(), Cas::Conflict);
    assert_eq!(value(&backend, &cipher).await, Some(1));
}

#[tokio::test]
async fn restore_does_not_replace_an_entry_created_while_it_runs() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    write(&backend, &cipher, 1).await;
    USERS.delete(backend.as_ref(), &cipher, "a").await.unwrap();

    backend.next(Op::Put, ENTRY, update_to(&backend, &cipher, 2));
    let error = USERS
        .restore::<u32>(backend.as_ref(), &cipher, "a")
        .await
        .err()
        .unwrap();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Conflict, "{:#}", error);
    assert_eq!(value(&backend, &cipher).await, Some(2));
}

/// Deletes the entry again right before its tombstone is, whichever way that
/// one goes.
fn delete_before_the_tombstone_goes(backend: &Arc<Faulty>, cipher: &Arc<Cipher>) {
    for op in [Op::Delete, Op::DeleteCas] {
        let (other, cipher) = (backend.sibling(), Arc::clone(cipher));
        let delete = async move {
            USERS.delete(other.as_ref(), &cipher, "a").await.unwrap();
        };
        backend.next(op, TOMBSTONE, Fault::After(Box::pin(delete)));
    }
}

/// Without that tombstone, the second delete would be one nobody can undo.
#[tokio::test]
async fn restore_leaves_the_tombstone_of_a_later_delete() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    write(&backend, &cipher, 1).await;
    USERS.delete(backend.as_ref(), &cipher, "a").await.unwrap();

    delete_before_the_tombstone_goes(&backend, &cipher);
    USERS.restore::<u32>(backend.as_ref(), &cipher, "a").await.unwrap();
    let backend = backend.sibling();
    assert_eq!(value(&backend, &cipher).await, None);
    USERS.restore::<u32>(backend.as_ref(), &cipher, "a").await.unwrap();
    assert_eq!(value(&backend, &cipher).await, Some(1));
}

#[tokio::test]
async fn the_sweep_leaves_the_tombstone_of_a_later_delete() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    write(&backend, &cipher, 1).await;
    USERS.delete(backend.as_ref(), &cipher, "a").await.unwrap();
    write(&backend, &cipher, 2).await;
    tokio::time::sleep(Duration::from_millis(5)).await;

    delete_before_the_tombstone_goes(&backend, &cipher);
    let config = {
        let mut built = GcConfig::default();
        built.tombstone_purge_age = Duration::ZERO;
        built
    };
    assert!(
        sweep(backend.as_ref(), &cipher, &USERS, &config)
            .await
            .unwrap()
            .is_complete()
    );
    let backend = backend.sibling();
    USERS.restore::<u32>(backend.as_ref(), &cipher, "a").await.unwrap();
    assert_eq!(value(&backend, &cipher).await, Some(2));
}

/// While the first delete is still archiving, the entry is deleted, written
/// again and deleted again. What `restore` owes is the last value.
#[tokio::test]
async fn a_slow_delete_does_not_take_over_the_tombstone_of_a_later_one() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    write(&backend, &cipher, 1).await;
    let etag = backend.get(ENTRY).await.unwrap().1.unwrap();

    let (other, other_cipher) = (backend.sibling(), Arc::clone(&cipher));
    let meanwhile = async move {
        USERS.delete(other.as_ref(), &other_cipher, "a").await.unwrap();
        write(&other, &other_cipher, 2).await;
        USERS.delete(other.as_ref(), &other_cipher, "a").await.unwrap();
    };
    let archive = format!("users/.history/a/{etag}.json");
    backend.next(Op::Put, &archive, Fault::After(Box::pin(meanwhile)));
    USERS.delete(backend.as_ref(), &cipher, "a").await.unwrap();

    USERS.restore::<u32>(backend.as_ref(), &cipher, "a").await.unwrap();
    assert_eq!(value(&backend, &cipher).await, Some(2));
}
