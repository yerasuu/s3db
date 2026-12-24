//! Giving something up whose delete doesn't land is an error, and trying again
//! finishes the job.

use crate::faulty::{Fault, Faulty, Op};
use s3db::backup::{
    BackupOptions, Destination, OnExisting, RestoreOptions, Source, backup_collection, restore_collection,
};
use s3db::ttl::{clear_expiry, expiry_of, set_expiry};
use s3db::{Collection, MultiIndex, SecondaryIndex, Segment, ShardedIndex};
use std::time::{Duration, UNIX_EPOCH};

const BY_EMAIL: SecondaryIndex = SecondaryIndex::new("idx", "email", Segment::Raw);
static USERS: Collection = Collection::new("users");

#[tokio::test]
async fn an_index_claim_that_is_still_there_was_not_released() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let backend = backend.as_ref();
    BY_EMAIL.claim_once(backend, &cipher, "a", &1u32).await.unwrap();
    BY_EMAIL.claim_once_typed(backend, &cipher, &7u64, &1u32).await.unwrap();
    backend.next(Op::Delete, &BY_EMAIL.key("a").unwrap(), Fault::Fail);
    backend.next(Op::Delete, &BY_EMAIL.key_typed(&7u64), Fault::Fail);

    assert!(BY_EMAIL.release(backend, "a").await.is_err());
    assert!(BY_EMAIL.release_typed(backend, &7u64).await.is_err());

    BY_EMAIL.release(backend, "a").await.unwrap();
    BY_EMAIL.release_typed(backend, &7u64).await.unwrap();
    let left = BY_EMAIL.resolve::<u32>(backend, &cipher, "a").await.unwrap();
    assert_eq!(left, (None, None));
    let left = BY_EMAIL.resolve_typed::<u32>(backend, &cipher, &7u64).await.unwrap();
    assert_eq!(left, (None, None));
}

/// The holder is read before the delete, so a claim that changes hands in
/// between must survive it.
#[tokio::test]
async fn a_claim_taken_over_during_its_release_is_left_alone() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let key = BY_EMAIL.key("a").unwrap();
    BY_EMAIL
        .claim_once(backend.as_ref(), &cipher, "a", &1u32)
        .await
        .unwrap();
    let (other, other_cipher) = (backend.sibling(), cipher.clone());
    let takeover = async move {
        BY_EMAIL.release(other.as_ref(), "a").await.unwrap();
        assert!(
            BY_EMAIL
                .claim_once(other.as_ref(), &other_cipher, "a", &2u32)
                .await
                .unwrap()
        );
    };
    backend.next(Op::DeleteCas, &key, Fault::After(Box::pin(takeover)));

    let released = BY_EMAIL.release_if_held_by(backend.as_ref(), &cipher, "a", &1u32).await;
    assert!(!released.unwrap());
    let (held, _) = BY_EMAIL.resolve::<u32>(backend.as_ref(), &cipher, "a").await.unwrap();
    assert_eq!(held, Some(2));

    backend.next(Op::DeleteCas, &key, Fault::Fail);
    let failed = BY_EMAIL.release_if_held_by(backend.as_ref(), &cipher, "a", &2u32).await;
    assert!(failed.is_err());
    let retried = BY_EMAIL.release_if_held_by(backend.as_ref(), &cipher, "a", &2u32).await;
    assert!(retried.unwrap());
    assert!(!backend.has_faults());
}

#[tokio::test]
async fn a_member_that_is_still_there_was_not_removed() {
    const BY_GENRE: MultiIndex = MultiIndex::new("idx", "genre", Segment::Raw);
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let backend = backend.as_ref();
    BY_GENRE.add_member(backend, &cipher, "action", "work").await.unwrap();
    backend.next(Op::Delete, "idx/genre/action/work.json", Fault::Fail);

    assert!(BY_GENRE.remove(backend, "action", "work").await.is_err());
    assert!(BY_GENRE.contains(backend, &cipher, "action", "work").await.unwrap());
    BY_GENRE.remove(backend, "action", "work").await.unwrap();
    assert!(!BY_GENRE.contains(backend, &cipher, "action", "work").await.unwrap());

    assert!(BY_GENRE.remove(backend, "action", "../work").await.is_err());
}

#[tokio::test]
async fn a_sharded_claim_that_is_still_there_was_not_released() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let backend = backend.as_ref();
    let index = ShardedIndex::new("idx", "name", Segment::Raw);
    index.claim_once(backend, &cipher, "a", &1u32).await.unwrap();
    backend.next(Op::DeleteCas, "idx/name/0/a.json", Fault::Fail);

    assert!(index.release(backend, &cipher, "a").await.is_err());
    index.release(backend, &cipher, "a").await.unwrap();
    let left = index.resolve::<u32>(backend, &cipher, "a").await.unwrap();
    assert_eq!(left, (None, None));
}

#[tokio::test]
async fn an_expiry_that_is_still_there_was_not_cancelled() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let backend = backend.as_ref();
    set_expiry(backend, &cipher, &USERS, "a", UNIX_EPOCH + Duration::from_secs(1))
        .await
        .unwrap();
    backend.next(Op::DeleteCas, "users/.expiry-at/a.json", Fault::Fail);

    assert!(clear_expiry(backend, &cipher, &USERS, "a").await.is_err());
    clear_expiry(backend, &cipher, &USERS, "a").await.unwrap();
    assert_eq!(expiry_of(backend, &cipher, &USERS, "a").await.unwrap(), None);
}

/// With its progress marker left behind, a later restore of the same backup
/// would take itself for already done.
#[tokio::test]
async fn a_restore_that_left_its_progress_behind_is_not_complete() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let backend = backend.as_ref();
    let restore = || {
        restore_collection(
            Source::new(backend, &cipher),
            Destination::new(backend, &cipher),
            &USERS,
            "daily",
            RestoreOptions::default().on_existing(OnExisting::Overwrite),
        )
    };
    let _ = USERS.put(backend, &cipher, "a", &1u32, None).await.unwrap();
    backup_collection(
        Source::new(backend, &cipher),
        Destination::new(backend, &cipher),
        &USERS,
        "daily",
        BackupOptions::default(),
    )
    .await
    .unwrap();
    backend.next(Op::Delete, "users/.restore.json", Fault::Fail);

    assert!(restore().await.is_err());
    restore().await.unwrap();

    USERS
        .update(backend, &cipher, "a", |value: &mut u32| {
            *value = 2;
            Ok(s3db::Update::Write)
        })
        .await
        .unwrap();
    restore().await.unwrap();
    let (restored, _) = USERS.get::<u32>(backend, &cipher, "a").await.unwrap();
    assert_eq!(restored, Some(1));
}

/// Reported as failed, it would be run again, and refused over the entries it had
/// brought back.
#[tokio::test]
async fn a_restore_whose_progress_went_without_a_reply_is_complete() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let backend = backend.as_ref();
    let (source, destination) = (Source::new(backend, &cipher), Destination::new(backend, &cipher));
    let _ = USERS.put(backend, &cipher, "a", &1u32, None).await.unwrap();
    backup_collection(source, destination, &USERS, "daily", BackupOptions::default())
        .await
        .unwrap();
    USERS.delete(backend, &cipher, "a").await.unwrap();
    backend.next(Op::Delete, "users/.restore.json", Fault::LandThenFail);

    restore_collection(source, destination, &USERS, "daily", RestoreOptions::default())
        .await
        .unwrap();
    assert_eq!(USERS.get::<u32>(backend, &cipher, "a").await.unwrap().0, Some(1));
}
