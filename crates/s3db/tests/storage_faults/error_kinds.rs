//! The class of what a call gives up on when the store gets in its way.

use crate::faulty::{Fault, Faulty, Op};
use futures::FutureExt;
use s3db::key_rotation::{forget_key, forget_key_unchecked, get_or_create_keyring, rotate};
use s3db::{Backend, ErrorKind, SpooledBackend};
use std::collections::HashMap;
use std::sync::Arc;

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
            let _ = other.put_cas(key, body, etag.as_deref()).await.unwrap();
        };
        backend.next(Op::Put, key, Fault::After(rewrite.boxed()));
    }
}

const CONFIG: &str = ".conf/encryption.json";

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

    backend.next(Op::Put, "notes/b", Fault::Fail);
    let queued = spooled.put_cas("notes/b", b"2".to_vec(), None).await;
    assert!(queued.is_err());
    let error = forget_key(&spooled, &ring, &old).await.unwrap_err();
    assert!(format!("{error:#}").contains("queued"), "{error:#}");
    assert_kind(&error, ErrorKind::Conflict);

    contend(&backend, CONFIG, 5);
    let error = forget_key_unchecked(backend.as_ref(), &ring, &old).await.unwrap_err();
    assert!(!backend.has_faults());
    assert_kind(&error, ErrorKind::Conflict);
}
