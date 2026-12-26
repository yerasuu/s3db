//! `Collection::update_existing` never creates what it was to change.

use crate::faulty::{Fault, Faulty, Op};
use s3db::{Backend, CacheConfig, CachedBackend, Cas, Cipher, Collection, ErrorKind, MAX_UPDATE_ATTEMPTS, Update};
use std::sync::Arc;

const COUNTS: Collection = Collection::new("counts");
const KEY: &str = "counts/a.json";

async fn stored(backend: &dyn Backend, cipher: &Cipher) -> Option<u32> {
    COUNTS.get::<u32>(backend, cipher, "a").await.unwrap().0
}

async fn increment(backend: &dyn Backend, cipher: &Cipher) -> anyhow::Result<Option<u32>> {
    let add = |count: &mut u32| {
        *count += 1;
        Ok(Update::Write)
    };
    COUNTS.update_existing(backend, cipher, "a", add).await
}

/// Another process that writes `value` over whatever there is.
async fn overwrite(other: Arc<Faulty>, cipher: Arc<Cipher>, value: u32) {
    let (_, etag) = COUNTS.get::<u32>(other.as_ref(), &cipher, "a").await.unwrap();
    let put = COUNTS.put(other.as_ref(), &cipher, "a", &value, etag.as_deref()).await;
    assert_eq!(put.unwrap(), Cas::Ok);
}

#[tokio::test]
async fn a_missing_entry_is_neither_changed_nor_created() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let called = |_: &mut u32| panic!("there is nothing to change");

    let updated = COUNTS
        .update_existing::<u32, _>(backend.as_ref(), &cipher, "a", called)
        .await;
    assert_eq!(updated.unwrap(), None);
    assert!(backend.list_prefix("").await.unwrap().is_empty());
}

#[tokio::test]
async fn a_change_is_derived_again_from_what_another_writer_stored() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    overwrite(backend.sibling(), cipher.clone(), 1).await;
    let other = overwrite(backend.sibling(), cipher.clone(), 10);
    backend.next(Op::Put, KEY, Fault::After(Box::pin(other)));

    assert_eq!(increment(backend.as_ref(), &cipher).await.unwrap(), Some(11));
    assert_eq!(stored(backend.as_ref(), &cipher).await, Some(11));
    assert!(!backend.has_faults());
}

#[tokio::test]
async fn an_entry_deleted_before_the_write_stays_deleted() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    overwrite(backend.sibling(), cipher.clone(), 1).await;
    let (other, other_cipher) = (backend.sibling(), cipher.clone());
    let delete = async move {
        COUNTS.delete(other.as_ref(), &other_cipher, "a").await.unwrap();
    };
    backend.next(Op::Put, KEY, Fault::After(Box::pin(delete)));

    assert_eq!(increment(backend.as_ref(), &cipher).await.unwrap(), None);
    assert_eq!(stored(backend.as_ref(), &cipher).await, None);
    assert!(!backend.has_faults());
}

#[tokio::test]
async fn neither_keep_nor_an_error_writes_anything() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    overwrite(backend.sibling(), cipher.clone(), 1).await;
    let before = COUNTS.get::<u32>(backend.as_ref(), &cipher, "a").await.unwrap();

    let keep = |count: &mut u32| {
        *count = 99;
        Ok(Update::Keep)
    };
    let kept = COUNTS.update_existing(backend.as_ref(), &cipher, "a", keep).await;
    assert_eq!(
        kept.unwrap(),
        Some(1),
        "what is stored, not what was left in the buffer"
    );
    let refuse = |_: &mut u32| Err(ErrorKind::InvalidInput.tag(anyhow::anyhow!("not this one")));
    let refused = COUNTS.update_existing(backend.as_ref(), &cipher, "a", refuse).await;
    assert_eq!(ErrorKind::of(&refused.unwrap_err()), ErrorKind::InvalidInput);

    let after = COUNTS.get::<u32>(backend.as_ref(), &cipher, "a").await.unwrap();
    assert_eq!(after, before);
}

/// Another process created it after this one looked for it.
#[tokio::test]
async fn a_remembered_absence_is_checked_before_giving_up() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    let ours = CachedBackend::new(backend.clone(), CacheConfig::default());
    assert_eq!(stored(&ours, &cipher).await, None);
    overwrite(backend.sibling(), cipher.clone(), 1).await;
    assert_eq!(stored(&ours, &cipher).await, None, "the cache is in play");

    assert_eq!(increment(&ours, &cipher).await.unwrap(), Some(2));
}

#[tokio::test]
async fn a_change_that_did_not_land_is_not_reported_as_made() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = Faulty::new(dir.path());
    overwrite(backend.sibling(), cipher.clone(), 1).await;
    backend.next(Op::Put, KEY, Fault::Fail);
    assert!(increment(backend.as_ref(), &cipher).await.is_err());
    assert_eq!(stored(backend.as_ref(), &cipher).await, Some(1));

    // Somebody else gets there first every time.
    for attempt in 0..MAX_UPDATE_ATTEMPTS {
        let write = overwrite(backend.sibling(), cipher.clone(), 100 + attempt);
        backend.next(Op::Put, KEY, Fault::After(Box::pin(write)));
    }
    let gave_up = increment(backend.as_ref(), &cipher).await.unwrap_err();
    assert_eq!(ErrorKind::of(&gave_up), ErrorKind::Conflict);
    let last = 100 + MAX_UPDATE_ATTEMPTS - 1;
    assert_eq!(stored(backend.as_ref(), &cipher).await, Some(last));
}
