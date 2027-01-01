//! Giving something up whose delete doesn't land is an error, and trying again
//! finishes the job.

use super::faulty::{Fault, Faulty, Op, Unconditional};
use s3db::backup::{
    BackupOptions, Destination, OnExisting, RestoreOptions, Source, abandon_restore, backup_collection,
    restore_collection,
};
use s3db::ttl::{clear_expiry, expiry_of, set_expiry};
use s3db::{Backend, Cas, Cipher, Collection, ErrorKind, MultiIndex, SecondaryIndex, Segment, ShardedIndex};
use std::path::Path;
use std::sync::Arc;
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
    backend.next(Op::DeleteCas, &BY_EMAIL.key("a").unwrap(), Fault::Fail);
    backend.next(Op::DeleteCas, &BY_EMAIL.key_typed(&7u64), Fault::Fail);

    assert!(BY_EMAIL.release(backend, "a").await.is_err());
    assert!(BY_EMAIL.release_typed(backend, &7u64).await.is_err());

    BY_EMAIL.release(backend, "a").await.unwrap();
    BY_EMAIL.release_typed(backend, &7u64).await.unwrap();
    let left = BY_EMAIL.resolve::<u32>(backend, &cipher, "a").await.unwrap();
    assert_eq!(left, (None, None));
    let left = BY_EMAIL.resolve_typed::<u32>(backend, &cipher, &7u64).await.unwrap();
    assert_eq!(left, (None, None));
}

/// It frees the value whoever has it, also if somebody writes the claim between its read and its delete.
#[tokio::test]
async fn a_release_takes_a_claim_that_changes_meanwhile_too() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let key = BY_EMAIL.key("a").unwrap();
    let store = backend.as_ref();
    BY_EMAIL.claim_once(store, &cipher, "a", &1u32).await.unwrap();
    let (other, other_cipher) = (backend.sibling(), cipher.clone());
    let confirm = async move {
        let confirmed = BY_EMAIL.confirm_claim(other.as_ref(), &other_cipher, "a", &1u32).await;
        assert!(confirmed.unwrap());
    };
    backend.next(Op::DeleteCas, &key, Fault::After(Box::pin(confirm)));

    BY_EMAIL.release(store, "a").await.unwrap();
    assert!(!backend.has_faults());
    assert!(BY_EMAIL.claim_once(store, &cipher, "a", &2u32).await.unwrap());
}

/// What can't be read, or not deleted on condition, can be given up all the same.
#[tokio::test]
async fn a_claim_and_a_member_go_without_their_version_being_known() {
    const BY_GENRE: MultiIndex = MultiIndex::new("idx", "genre", Segment::Raw);
    let dir = tempfile::tempdir().unwrap();
    let (faulty, cipher) = Faulty::new(dir.path());
    let unconditional = Unconditional(faulty.clone());
    let entry = BY_GENRE.entry_key("action", "work").unwrap();
    for (store, is_damaged) in [(faulty.as_ref() as &dyn Backend, true), (&unconditional, false)] {
        assert!(BY_EMAIL.claim_once(store, &cipher, "a", &1u32).await.unwrap());
        BY_GENRE.add_member(store, &cipher, "action", "work").await.unwrap();
        if is_damaged {
            faulty.next(Op::Get, &BY_EMAIL.key("a").unwrap(), Fault::Corrupt);
            faulty.next(Op::Get, &entry, Fault::Corrupt);
        }
        BY_EMAIL.release(store, "a").await.unwrap();
        BY_GENRE.remove(store, "action", "work").await.unwrap();
        assert!(!faulty.has_faults());
        assert_eq!(BY_EMAIL.resolve::<u32>(store, &cipher, "a").await.unwrap().0, None);
        assert!(!BY_GENRE.contains(store, &cipher, "action", "work").await.unwrap());
        // Nor is it an error that there is none.
        BY_EMAIL.release(store, "a").await.unwrap();
        BY_GENRE.remove(store, "action", "work").await.unwrap();
    }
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
    backend.next(Op::DeleteCas, "idx/genre/action/work.json", Fault::Fail);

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
    assert_eq!(USERS.put(backend, &cipher, "a", &1u32, None).await.unwrap(), Cas::Ok);
    backup_collection(
        Source::new(backend, &cipher),
        Destination::new(backend, &cipher),
        &USERS,
        "daily",
        BackupOptions::default(),
    )
    .await
    .unwrap();
    backend.next(Op::DeleteCas, "users/.restore.json", Fault::Fail);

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
    assert_eq!(USERS.put(backend, &cipher, "a", &1u32, None).await.unwrap(), Cas::Ok);
    backup_collection(source, destination, &USERS, "daily", BackupOptions::default())
        .await
        .unwrap();
    USERS.delete(backend, &cipher, "a").await.unwrap();
    backend.next(Op::DeleteCas, "users/.restore.json", Fault::LandThenFail);

    restore_collection(source, destination, &USERS, "daily", RestoreOptions::default())
        .await
        .unwrap();
    assert_eq!(USERS.get::<u32>(backend, &cipher, "a").await.unwrap().0, Some(1));
}

not_over_ballots! {
    "its rival rewrites the same bytes: an etag of S3 is their MD5, so nothing changes for the write",
/// Whoever wrote it goes on from it.
#[tokio::test]
async fn a_restore_leaves_a_cursor_that_another_runner_wrote() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let store = backend.as_ref();
    let (source, destination) = (Source::new(store, &cipher), Destination::new(store, &cipher));
    assert_eq!(USERS.put(store, &cipher, "a", &1u32, None).await.unwrap(), Cas::Ok);
    backup_collection(source, destination, &USERS, "daily", BackupOptions::default())
        .await
        .unwrap();
    USERS.delete(store, &cipher, "a").await.unwrap();
    let other = backend.sibling();
    let checkpoint = async move {
        let (body, etag) = other.get(CURSOR).await.unwrap();
        let written = other.put_cas(CURSOR, body, etag.as_deref()).await.unwrap();
        assert_eq!(written, Cas::Ok);
    };
    backend.next(Op::DeleteCas, CURSOR, Fault::After(Box::pin(checkpoint)));

    let error = restore_collection(source, destination, &USERS, "daily", RestoreOptions::default())
        .await
        .unwrap_err();

    assert_eq!(ErrorKind::of(&error), ErrorKind::Conflict, "{error:#}");
    assert!(!backend.has_faults());
    assert!(store.get(CURSOR).await.unwrap().1.is_some());
}
}

const CURSOR: &str = "users/.restore.json";

/// A store whose restore of the backup `daily`, of
/// `a` and `b`, stopped before `b`.
async fn half_restored(root: &Path) -> (Arc<Faulty>, Arc<Cipher>) {
    let (faulty, cipher) = Faulty::new(root);
    let backend = faulty.as_ref();
    for name in ["a", "b"] {
        assert_eq!(USERS.put(backend, &cipher, name, &1u32, None).await.unwrap(), Cas::Ok);
    }
    let (source, destination) = (Source::new(backend, &cipher), Destination::new(backend, &cipher));
    backup_collection(source, destination, &USERS, "daily", BackupOptions::default())
        .await
        .unwrap();
    for name in ["a", "b"] {
        let replace = |value: &mut u32| {
            *value = 2;
            Ok(s3db::Update::Write)
        };
        USERS.update(backend, &cipher, name, replace).await.unwrap();
    }
    faulty.next(Op::Put, "users/b.json", Fault::Fail);
    assert!(restore_daily(backend, &cipher).await.is_err());
    (faulty, cipher)
}

async fn restore_daily(backend: &dyn Backend, cipher: &Cipher) -> anyhow::Result<()> {
    let overwrite = RestoreOptions::default().on_existing(OnExisting::Overwrite);
    let (source, destination) = (Source::new(backend, cipher), Destination::new(backend, cipher));
    restore_collection(source, destination, &USERS, "daily", overwrite).await?;
    Ok(())
}

/// It is the only way out once the backup is gone.
#[tokio::test]
async fn an_unfinished_restore_is_abandoned() {
    let dir = tempfile::tempdir().unwrap();
    let (faulty, cipher) = half_restored(dir.path()).await;
    let backend = faulty.as_ref();

    let abandoned = abandon_restore(backend, &cipher, &USERS).await.unwrap();

    assert_eq!(abandoned.backup_id, "daily");
    assert_eq!(backend.get(CURSOR).await.unwrap().1, None);
    let none = abandon_restore(backend, &cipher, &USERS).await.unwrap_err();
    assert!(none.to_string().contains("no unfinished restore"), "{none:#}");
    restore_daily(backend, &cipher).await.unwrap();
    let (restored, _) = USERS.get::<u32>(backend, &cipher, "b").await.unwrap();
    assert_eq!(restored, Some(1));
}

/// A checkpoint that landed after the last look at the cursor used to go with it, and so did the cursor of another
/// restore once this one was done.
#[tokio::test]
async fn no_cursor_is_deleted_without_conditional_deletes() {
    let dir = tempfile::tempdir().unwrap();
    let (faulty, cipher) = half_restored(dir.path()).await;
    let backend = Unconditional(faulty.clone());
    let left = backend.get(CURSOR).await.unwrap();

    let refused = abandon_restore(&backend, &cipher, &USERS).await.unwrap_err();

    assert_eq!(ErrorKind::of(&refused), ErrorKind::Refused, "{refused:#}");
    assert_eq!(backend.get(CURSOR).await.unwrap(), left);

    let refused = restore_daily(&backend, &cipher).await.unwrap_err();

    assert_eq!(ErrorKind::of(&refused), ErrorKind::Refused, "{refused:#}");
    assert!(backend.get(CURSOR).await.unwrap().1.is_some());
    let (restored, _) = USERS.get::<u32>(&backend, &cipher, "b").await.unwrap();
    assert_eq!(restored, Some(1));
}

not_over_ballots! {
    "its rival rewrites the same bytes: an etag of S3 is their MD5, so nothing changes for the write",
#[tokio::test]
async fn a_restore_that_went_on_is_not_abandoned() {
    let dir = tempfile::tempdir().unwrap();
    let (faulty, cipher) = half_restored(dir.path()).await;
    let backend = faulty.as_ref();
    let other = faulty.sibling();
    let checkpoint = async move {
        let (body, etag) = other.get(CURSOR).await.unwrap();
        let written = other.put_cas(CURSOR, body, etag.as_deref()).await.unwrap();
        assert_eq!(written, Cas::Ok);
    };
    faulty.next(Op::DeleteCas, CURSOR, Fault::After(Box::pin(checkpoint)));

    let refused = abandon_restore(backend, &cipher, &USERS).await.unwrap_err();

    assert_eq!(ErrorKind::of(&refused), ErrorKind::Conflict, "{refused:#}");
    assert!(!faulty.has_faults());
    assert!(backend.get(CURSOR).await.unwrap().1.is_some());

    faulty.next(Op::DeleteCas, CURSOR, Fault::Fail);
    assert!(abandon_restore(backend, &cipher, &USERS).await.is_err());
    abandon_restore(backend, &cipher, &USERS).await.unwrap();
}
}

/// The restore that was given up finds out at its next checkpoint.
#[tokio::test]
async fn a_running_restore_stops_once_abandoned() {
    let dir = tempfile::tempdir().unwrap();
    let (faulty, cipher) = half_restored(dir.path()).await;
    let (other, other_cipher) = (faulty.sibling(), cipher.clone());
    let abandon = async move {
        abandon_restore(other.as_ref(), &other_cipher, &USERS).await.unwrap();
    };
    faulty.next(Op::Put, "users/b.json", Fault::After(Box::pin(abandon)));

    let stopped = restore_daily(faulty.as_ref(), &cipher).await.unwrap_err();

    assert_eq!(ErrorKind::of(&stopped), ErrorKind::Conflict, "{stopped:#}");
    assert_eq!(faulty.get(CURSOR).await.unwrap().1, None);
}
