//! An index claim and the entry it points to are two objects: `confirm_claim` and
//! `release_if_unused` keep them together whatever happens between two requests.

use super::faulty::{Fault, Faulty, Marking, Op};
use s3db::{Backend, Cas, Cipher, Collection, ErrorKind, IndexHasher, SecondaryIndex, Segment, get_json_uncached};
use std::sync::Arc;

const BY_EMAIL: SecondaryIndex = SecondaryIndex::new("idx", "email", Segment::Raw);
const KEY: &str = "idx/email/a.json";
/// Entry to the value it has.
const USERS: Collection = Collection::new("users");

async fn holder(backend: &dyn Backend, cipher: &Cipher) -> Option<String> {
    BY_EMAIL.resolve(backend, cipher, "a").await.unwrap().0
}

async fn has_value(backend: &dyn Backend, cipher: &Cipher, user: &str) -> anyhow::Result<bool> {
    let key = USERS.key(user)?;
    Ok(get_json_uncached::<String>(backend, &key, cipher).await?.0 == "a")
}

async fn store_value(backend: &dyn Backend, cipher: &Cipher, user: &str) {
    assert_eq!(USERS.put(backend, cipher, user, &"a", None).await.unwrap(), Cas::Ok);
}

async fn claim(backend: &dyn Backend, cipher: &Cipher, user: &str) -> anyhow::Result<bool> {
    BY_EMAIL
        .claim_self_healing(backend, cipher, "a", &user.to_string(), |held: String| async move {
            has_value(backend, cipher, &held).await
        })
        .await
}

async fn confirm(backend: &dyn Backend, cipher: &Cipher, user: &str) -> anyhow::Result<bool> {
    BY_EMAIL.confirm_claim(backend, cipher, "a", &user.to_string()).await
}

async fn release(backend: &dyn Backend, cipher: &Cipher, user: &str) -> anyhow::Result<bool> {
    BY_EMAIL
        .release_if_unused(backend, cipher, "a", &user.to_string(), || {
            has_value(backend, cipher, user)
        })
        .await
}

#[tokio::test]
async fn a_claim_taken_over_before_its_entry_was_written_is_not_confirmed() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let store = backend.as_ref();
    assert!(claim(store, &cipher, "ana").await.unwrap());
    assert!(claim(store, &cipher, "bob").await.unwrap(), "ana has no entry yet");
    store_value(store, &cipher, "ana").await;

    assert!(!confirm(store, &cipher, "ana").await.unwrap());
    assert_eq!(holder(store, &cipher).await.unwrap(), "bob");
}

/// Bob finds ana's claim stale, and she writes her entry and confirms before he
/// replaces it.
#[tokio::test]
async fn a_confirmed_claim_stops_whoever_had_found_it_stale() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let store = backend.as_ref();
    assert!(claim(store, &cipher, "ana").await.unwrap());
    let (hers, her_cipher) = (backend.sibling(), cipher.clone());
    let finish = async move {
        store_value(hers.as_ref(), &her_cipher, "ana").await;
        assert!(confirm(hers.as_ref(), &her_cipher, "ana").await.unwrap());
    };
    // His first write is the attempt to create the claim.
    backend.next(Op::Put, KEY, Fault::After(Box::pin(async {})));
    backend.next(Op::Put, KEY, Fault::After(Box::pin(finish)));

    assert!(!claim(store, &cipher, "bob").await.unwrap());
    assert_eq!(holder(store, &cipher).await.unwrap(), "ana");
    assert!(!backend.has_faults());
}

/// Without encryption two seals of the same claim must differ too.
#[tokio::test]
async fn confirming_changes_the_etag_of_a_claim_that_was_right() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let store = backend.as_ref();
    let plain = Cipher::disabled();
    let hasher = IndexHasher::get_or_create(store, &cipher).await.unwrap();
    for (cipher, segment) in [
        (cipher.as_ref(), Segment::Base64),
        (cipher.as_ref(), Segment::Hashed(hasher)),
        (&plain, Segment::Raw),
    ] {
        let index = SecondaryIndex::new("idx", "slug", segment);
        assert!(
            index.confirm_claim(store, cipher, "a", &1u32).await.unwrap(),
            "claims it"
        );
        let (sealed, etag) = store.get(&index.key("a").unwrap()).await.unwrap();
        assert!(index.confirm_claim(store, cipher, "a", &1u32).await.unwrap());
        let (resealed, new_etag) = store.get(&index.key("a").unwrap()).await.unwrap();
        assert_ne!(etag, new_etag, "{index:?}");
        // What S3 takes its etag from.
        assert_ne!(sealed, resealed, "{index:?}");
        assert_eq!(index.resolve::<u32>(store, cipher, "a").await.unwrap().0, Some(1));
        assert!(!index.confirm_claim(store, cipher, "a", &2u32).await.unwrap());
        index.release(store, "a").await.unwrap();
    }
}

#[tokio::test]
async fn a_claim_released_while_it_is_confirmed_is_made_again() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let store = backend.as_ref();
    assert!(claim(store, &cipher, "ana").await.unwrap());
    let other = backend.sibling();
    let free = async move { BY_EMAIL.release(other.as_ref(), "a").await.unwrap() };
    backend.next(Op::Put, KEY, Fault::After(Box::pin(free)));

    assert!(confirm(store, &cipher, "ana").await.unwrap());
    assert_eq!(holder(store, &cipher).await.unwrap(), "ana");
    assert!(!backend.has_faults());
}

#[tokio::test]
async fn a_confirmation_whose_reply_is_lost_is_an_error_and_can_be_repeated() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let store = backend.as_ref();
    assert!(claim(store, &cipher, "ana").await.unwrap());
    for fault in [Fault::Fail, Fault::LandThenFail] {
        backend.next(Op::Put, KEY, fault);
        assert!(confirm(store, &cipher, "ana").await.is_err());
        assert!(confirm(store, &cipher, "ana").await.unwrap());
    }
    // One that landed and is answered with a conflict is still ours.
    backend.next(Op::Put, KEY, Fault::LandThenConflict);
    assert!(confirm(store, &cipher, "ana").await.unwrap());
    assert!(!backend.has_faults());
}

#[tokio::test]
async fn confirming_a_claim_that_keeps_changing_gives_up() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    assert!(claim(backend.as_ref(), &cipher, "ana").await.unwrap());
    for _ in 0..s3db::MAX_UPDATE_ATTEMPTS {
        backend.next(Op::Put, KEY, Fault::LandThenConflict);
    }
    let gave_up = confirm(backend.as_ref(), &cipher, "ana").await.unwrap_err();
    assert_eq!(ErrorKind::of(&gave_up), ErrorKind::Conflict);
}

#[tokio::test]
async fn only_an_unused_claim_of_the_holder_is_released() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    for store in [
        backend.clone() as Arc<dyn Backend>,
        Arc::new(Marking::new(&backend, KEY)),
    ] {
        let store = store.as_ref();
        assert!(release(store, &cipher, "ana").await.unwrap(), "nobody has it");
        assert!(claim(store, &cipher, "ana").await.unwrap());
        assert!(!release(store, &cipher, "bob").await.unwrap());
        store_value(store, &cipher, "ana").await;
        assert!(!release(store, &cipher, "ana").await.unwrap(), "it is used");
        assert_eq!(holder(store, &cipher).await.unwrap(), "ana");

        let gone = store.delete("users/ana.json").await.unwrap();
        assert_eq!(gone.confirmed, 1);
        assert!(release(store, &cipher, "ana").await.unwrap());
        assert_eq!(holder(store, &cipher).await, None);
    }
}

/// The entry gets the value right after it was looked at, and its claim is confirmed.
#[tokio::test]
async fn a_claim_confirmed_during_its_release_stays() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let store = backend.as_ref();
    assert!(claim(store, &cipher, "ana").await.unwrap());
    let (hers, her_cipher) = (backend.sibling(), cipher.clone());
    let finish = async move {
        store_value(hers.as_ref(), &her_cipher, "ana").await;
        assert!(confirm(hers.as_ref(), &her_cipher, "ana").await.unwrap());
    };
    backend.next(Op::DeleteCas, KEY, Fault::After(Box::pin(finish)));

    assert!(!release(store, &cipher, "ana").await.unwrap());
    assert_eq!(holder(store, &cipher).await.unwrap(), "ana");
    assert!(!backend.has_faults());
}

#[tokio::test]
async fn a_claim_whose_use_is_unknown_stays() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let store = backend.as_ref();
    assert!(claim(store, &cipher, "ana").await.unwrap());
    backend.next(Op::Get, "users/ana.json", Fault::Fail);
    assert!(release(store, &cipher, "ana").await.is_err());
    backend.next(Op::DeleteCas, KEY, Fault::Fail);
    assert!(release(store, &cipher, "ana").await.is_err());
    assert_eq!(holder(store, &cipher).await.unwrap(), "ana");

    // Landed, and a second call says so.
    backend.next(Op::DeleteCas, KEY, Fault::LandThenFail);
    assert!(release(store, &cipher, "ana").await.is_err());
    assert!(release(store, &cipher, "ana").await.unwrap());
}

/// Whoever had it releases it once the claim was refused, before it is read or before it is replaced. Nobody has it then,
/// and no holder is made up for that: the default one is a claimant here, and would pass for a genuine one.
#[tokio::test]
async fn a_claim_released_before_it_is_taken_over_is_made_again() {
    for (at, puts_before) in [(Op::Get, 0), (Op::Put, 1)] {
        for claimant in ["", "bob"] {
            let dir = tempfile::tempdir().unwrap();
            let (backend, cipher) = Faulty::new(dir.path());
            let store = backend.as_ref();
            assert!(claim(store, &cipher, "ana").await.unwrap());
            for _ in 0..puts_before {
                backend.next(Op::Put, KEY, Fault::After(Box::pin(async {})));
            }
            let other = backend.sibling();
            let free = async move { BY_EMAIL.release(other.as_ref(), "a").await.unwrap() };
            backend.next(at, KEY, Fault::After(Box::pin(free)));
            let only_ana_is_stale = |held: String| async move { Ok(held != "ana") };

            let claimed = BY_EMAIL
                .claim_self_healing(store, &cipher, "a", &claimant.to_string(), only_ana_is_stale)
                .await;

            assert!(claimed.unwrap(), "{claimant:?}: it is free");
            assert_eq!(holder(store, &cipher).await.as_deref(), Some(claimant));
            assert!(!backend.has_faults());
        }
    }
}

/// One that is there is somebody's, also if its value is the default.
#[tokio::test]
async fn a_default_value_that_is_claimed_is_a_holder_like_any_other() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let store = backend.as_ref();
    assert!(claim(store, &cipher, "").await.unwrap());
    assert!(claim(store, &cipher, "").await.unwrap(), "it has it already");
    let is_genuine = |held: String| async move { Ok(held.is_empty()) };
    let claimed = BY_EMAIL
        .claim_self_healing(store, &cipher, "a", &"bob".to_string(), is_genuine)
        .await;
    assert!(!claimed.unwrap());
    assert_eq!(holder(store, &cipher).await.as_deref(), Some(""));
}
