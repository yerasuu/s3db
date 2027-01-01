//! The class of what a call gives up on when the store gets in its way.

use super::faulty::{Fault, Faulty, Op};
use futures::FutureExt;
use s3db::key_rotation::{forget_key, forget_key_unchecked, get_or_create_keyring, rotate};
use s3db::{
    Backend, Cas, ErrorKind, INDEX_HASH_KEY, IndexHasher, SecondaryIndex, Segment, SpooledBackend, UpdateOp,
    UpdateState, WriterLease, put_json, recover_stale_updates, run_update,
};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

#[track_caller]
fn assert_kind(error: &anyhow::Error, kind: ErrorKind) {
    assert_eq!(ErrorKind::of(error), kind, "{error:#}");
}

/// Another writer gets to `key` before each of the next `times` writes of it,
/// with the same content.
fn contend(backend: &Arc<Faulty>, key: &'static str, times: usize) {
    for _ in 0..times {
        let other = backend.sibling();
        let rewrite = async move {
            let (body, etag) = other.get(key).await.unwrap();
            assert_eq!(other.put_cas(key, body, etag.as_deref()).await.unwrap(), Cas::Ok);
        };
        backend.next(Op::Put, key, Fault::After(rewrite.boxed()));
    }
}

const CONFIG: &str = ".conf/encryption.json";

not_over_ballots! {
    "its rival rewrites the same bytes: an etag of S3 is their MD5, so nothing changes for the write",
#[tokio::test]
async fn a_key_that_cannot_be_forgotten_yet_is_a_conflict() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, _) = Faulty::new(dir.path());
    let mut ring = get_or_create_keyring(backend.as_ref(), "one", &HashMap::new())
        .await
        .unwrap();
    let old = ring.active_key_id().to_string();
    let error = forget_key(backend.as_ref(), &ring, &old).await.unwrap_err();
    assert_kind(&error, ErrorKind::InvalidInput);

    let spool = dir.path().join("spool");
    let spooled = SpooledBackend::new(backend.clone(), &spool);
    let sealed = ring
        .cipher()
        .unwrap()
        .seal("notes/a", b"1", s3db::CompressionStrategy::None);
    assert_eq!(
        backend.put_cas("notes/a", sealed.unwrap(), None).await.unwrap(),
        s3db::Cas::Ok
    );
    rotate(backend.as_ref(), &mut ring, "two").await.unwrap();

    let error = forget_key(backend.as_ref(), &ring, &old).await.unwrap_err();
    assert_kind(&error, ErrorKind::Conflict);

    spooled.enqueue("notes/b", b"2".to_vec(), None).await.unwrap();
    let error = forget_key(&spooled, &ring, &old).await.unwrap_err();
    assert!(format!("{error:#}").contains("queued"), "{error:#}");
    assert_kind(&error, ErrorKind::Conflict);

    contend(&backend, CONFIG, 5);
    let error = forget_key_unchecked(backend.as_ref(), &ring, &old).await.unwrap_err();
    assert!(!backend.has_faults());
    assert_kind(&error, ErrorKind::Conflict);
}
}

not_over_ballots! {
    "its rival rewrites the same bytes: an etag of S3 is their MD5, so nothing changes for the write",
#[tokio::test]
async fn a_rehash_that_loses_every_write_is_a_conflict() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    IndexHasher::get_or_create(backend.as_ref(), &cipher).await.unwrap();

    contend(&backend, INDEX_HASH_KEY, 5);
    let error = IndexHasher::begin_rehash(backend.as_ref(), &cipher).await.unwrap_err();
    assert_kind(&error, ErrorKind::Conflict);

    let next = IndexHasher::begin_rehash(backend.as_ref(), &cipher).await.unwrap();
    contend(&backend, INDEX_HASH_KEY, 5);
    let error = IndexHasher::complete_rehash(backend.as_ref(), &cipher, &next)
        .await
        .unwrap_err();
    assert_kind(&error, ErrorKind::Conflict);
    contend(&backend, INDEX_HASH_KEY, 5);
    let error = IndexHasher::abandon_rehash(backend.as_ref(), &cipher, &next)
        .await
        .unwrap_err();
    assert_kind(&error, ErrorKind::Conflict);
    assert!(!backend.has_faults());
}
}

#[tokio::test]
async fn a_secret_that_keeps_appearing_and_disappearing_is_a_conflict() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    // A secret that opens: one that didn't would be damage, not contention.
    IndexHasher::get_or_create(backend.as_ref(), &cipher).await.unwrap();
    let secret = backend.get(INDEX_HASH_KEY).await.unwrap().0;
    backend.delete(INDEX_HASH_KEY).await.unwrap().ensure_complete().unwrap();
    for _ in 0..5 {
        let (other, secret) = (backend.sibling(), secret.clone());
        let appear = async move {
            assert_eq!(other.put_cas(INDEX_HASH_KEY, secret, None).await.unwrap(), Cas::Ok);
        };
        backend.next(Op::Put, INDEX_HASH_KEY, Fault::After(appear.boxed()));
        // Every read, the first one too, finds it gone again.
        let other = backend.sibling();
        let disappear = async move {
            other.delete(INDEX_HASH_KEY).await.unwrap().ensure_complete().unwrap();
        };
        backend.next(Op::Get, INDEX_HASH_KEY, Fault::After(disappear.boxed()));
    }
    let error = IndexHasher::get_or_create(backend.as_ref(), &cipher).await.unwrap_err();
    assert_kind(&error, ErrorKind::Conflict);
}

/// Two instances set a bucket up at once: the entries that one finds are of the
/// secret the other has just created, not of a lost one.
#[tokio::test]
async fn a_secret_created_and_used_meanwhile_is_not_taken_for_lost() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let (other, key) = (backend.sibling(), cipher.clone());
    let set_up = async move {
        let hasher = IndexHasher::get_or_create(other.as_ref(), &key).await.unwrap();
        let emails = SecondaryIndex::new("users.index", "email", Segment::Hashed(hasher));
        assert!(emails.claim_once(other.as_ref(), &key, "ana", &1u32).await.unwrap());
    };
    // After the secret was seen to be missing, and before its entries are looked for.
    backend.next(Op::List, "", Fault::After(set_up.boxed()));

    let hasher = IndexHasher::get_or_create(backend.as_ref(), &cipher).await.unwrap();
    assert!(!backend.has_faults());
    let emails = SecondaryIndex::new("users.index", "email", Segment::Hashed(hasher));
    let found = emails.resolve::<u32>(backend.as_ref(), &cipher, "ana").await.unwrap();
    assert_eq!(found.0, Some(1));
}

not_over_ballots! {
    "its rival rewrites the same bytes: an etag of S3 is their MD5, so nothing changes for the write",
#[tokio::test]
async fn a_renewal_that_loses_every_write_is_unconfirmed() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let ttl = Duration::from_secs(60);
    let mut lease = WriterLease::acquire(backend.as_ref(), &cipher, "events", "first", ttl)
        .await
        .unwrap();
    contend(&backend, "events/WRITER-LEASE.json", 4);
    let error = lease.renew(backend.as_ref(), &cipher).await.unwrap_err();
    assert!(!backend.has_faults());
    assert_kind(&error, ErrorKind::Unconfirmed);
}
}

not_over_ballots! {
    "its rival rewrites the same bytes: an etag of S3 is their MD5, so nothing changes for the write",
/// It already happened, so the sweep that can't finish it is one to call again.
#[tokio::test]
async fn a_committed_write_that_keeps_being_overtaken_is_a_conflict() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    const KEY: &str = "data/a.json";
    assert_eq!(
        put_json(backend.as_ref(), KEY, &1i64, None, &cipher).await.unwrap(),
        Cas::Ok
    );
    let (_, etag) = backend.get(KEY).await.unwrap();
    backend.next(Op::Put, KEY, Fault::Fail);
    let op = UpdateOp::update(KEY.into(), &2i64, etag.as_deref().unwrap()).unwrap();
    let report = run_update(backend.as_ref(), &cipher, vec![op]).await.unwrap();
    assert_eq!(report.state, UpdateState::Unfinished);
    tokio::time::sleep(Duration::from_millis(5)).await;

    contend(&backend, KEY, 2);
    let error = recover_stale_updates(backend.as_ref(), &cipher, Duration::ZERO)
        .await
        .unwrap_err();

    assert!(!backend.has_faults());
    assert_kind(&error, ErrorKind::Conflict);
}
}
