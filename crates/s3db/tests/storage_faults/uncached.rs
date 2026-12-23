//! What another process wrote after this one cached the key, on the stack
//! `build_resilient_backend` composes with a request cache on top.

use crate::faulty::{Fault, Faulty, Op};
use s3db::ttl::{clear_expiry, expire_due, expiry_of, set_expiry};
use s3db::{
    Backend, Cas, Cipher, Collection, ExpiryConfig, NoopMetrics, PurgeState, RequestCache, ResilienceConfig, Tombstone,
    UpdateOp, build_resilient_backend, get_json, put_json, run_update,
};
use std::path::Path;
use std::sync::Arc;

const SESSIONS: Collection = Collection::new("sessions");

struct Setup {
    /// The driver under `ours`.
    faulty: Arc<Faulty>,
    ours: RequestCache,
    theirs: Arc<Faulty>,
    cipher: Arc<Cipher>,
}

fn setup(root: &Path) -> Setup {
    let (faulty, cipher) = Faulty::new(&root.join("bucket"));
    let config = ResilienceConfig {
        local_dir: root.join("local"),
        ..ResilienceConfig::default()
    };
    let stack = build_resilient_backend(faulty.clone(), config, Arc::new(NoopMetrics)).backend;
    Setup {
        ours: RequestCache::new(stack),
        theirs: faulty.sibling(),
        faulty,
        cipher,
    }
}

async fn write(backend: &dyn Backend, key: &str, body: &[u8]) {
    let (_, etag) = backend.get(key).await.unwrap();
    backend.put_cas(key, body.to_vec(), etag.as_deref()).await.unwrap();
}

#[tokio::test]
async fn an_uncached_read_sees_a_foreign_write_and_so_do_the_reads_after_it() {
    let dir = tempfile::tempdir().unwrap();
    let s = setup(dir.path());
    write(s.theirs.as_ref(), "a", b"v1").await;
    assert_eq!(s.ours.get("a").await.unwrap().0, b"v1");
    write(s.theirs.as_ref(), "a", b"v2").await;
    assert_eq!(s.ours.get("a").await.unwrap().0, b"v1", "the caches are in play");

    assert_eq!(s.ours.get_uncached("a").await.unwrap().0, b"v2");

    // Kept by the caches, or this would fail.
    s.faulty.next(Op::Get, "a", Fault::Fail);
    assert_eq!(s.ours.get("a").await.unwrap().0, b"v2");
    assert!(s.faulty.has_faults());
}

/// An uncached read is retried like any other.
#[tokio::test]
async fn an_uncached_read_goes_through_the_retries() {
    let dir = tempfile::tempdir().unwrap();
    let s = setup(dir.path());
    write(s.theirs.as_ref(), "a", b"v1").await;
    s.faulty.next(Op::Get, "a", Fault::Fail);
    assert_eq!(s.ours.get_uncached("a").await.unwrap().0, b"v1");
    assert!(!s.faulty.has_faults());
}

#[tokio::test]
async fn an_update_with_an_outdated_etag_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let s = setup(dir.path());
    put_json(s.theirs.as_ref(), "a", &1u32, None, &s.cipher).await.unwrap();
    let (_, outdated) = get_json::<u32>(&s.ours, "a", &s.cipher).await.unwrap();
    put_json(s.theirs.as_ref(), "a", &2u32, outdated.as_deref(), &s.cipher)
        .await
        .unwrap();

    let op = UpdateOp::update("a".into(), &3u32, &outdated.unwrap()).unwrap();
    assert!(!run_update(&s.ours, &s.cipher, vec![op]).await.unwrap().applied);
    assert_eq!(
        get_json::<u32>(s.theirs.as_ref(), "a", &s.cipher).await.unwrap().0,
        2,
        "the other process's write is still there"
    );
}

/// The sweep would take the new due marker for a leftover of the deadline it
/// has cached, and delete the only thing that makes the entry expire.
#[tokio::test]
async fn an_entry_another_process_made_expire_sooner_expires() {
    let dir = tempfile::tempdir().unwrap();
    let s = setup(dir.path());
    SESSIONS
        .put(s.theirs.as_ref(), &s.cipher, "a", &1u32, None)
        .await
        .unwrap();
    set_expiry(&s.ours, &s.cipher, &SESSIONS, "a", 9_000).await.unwrap();
    assert_eq!(
        expiry_of(&s.ours, &s.cipher, &SESSIONS, "a").await.unwrap(),
        Some(9_000)
    );
    set_expiry(s.theirs.as_ref(), &s.cipher, &SESSIONS, "a", 1_000)
        .await
        .unwrap();

    let report = expire_due(&s.ours, &s.cipher, &SESSIONS, 2_000, &ExpiryConfig::default()).await;
    assert_eq!(report.unwrap().expired, 1);
}

#[tokio::test]
async fn an_expiry_set_by_another_process_is_cleared() {
    let dir = tempfile::tempdir().unwrap();
    let s = setup(dir.path());
    assert_eq!(expiry_of(&s.ours, &s.cipher, &SESSIONS, "a").await.unwrap(), None);
    set_expiry(s.theirs.as_ref(), &s.cipher, &SESSIONS, "a", 1_000)
        .await
        .unwrap();

    clear_expiry(&s.ours, &s.cipher, &SESSIONS, "a").await.unwrap();
    let left = expiry_of(s.theirs.as_ref(), &s.cipher, &SESSIONS, "a").await.unwrap();
    assert_eq!(left, None);
}

/// `a`, created by the other process after this one cached that it isn't there.
async fn created_unseen(s: &Setup) {
    let ours = async || SESSIONS.get::<u32>(&s.ours, &s.cipher, "a").await.unwrap().0;
    assert_eq!(ours().await, None);
    SESSIONS
        .put(s.theirs.as_ref(), &s.cipher, "a", &1u32, None)
        .await
        .unwrap();
    assert_eq!(ours().await, None, "the caches are in play");
}

async fn stored(s: &Setup) -> Option<u32> {
    SESSIONS.get(s.theirs.as_ref(), &s.cipher, "a").await.unwrap().0
}

#[tokio::test]
async fn an_entry_another_process_created_is_deleted() {
    for keeps_a_copy in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let s = setup(dir.path());
        created_unseen(&s).await;

        if keeps_a_copy {
            SESSIONS.delete(&s.ours, &s.cipher, "a").await.unwrap();
        } else {
            let deleted = SESSIONS.delete_without_archive(&s.ours, &s.cipher, "a").await;
            deleted.unwrap();
        }
        assert_eq!(stored(&s).await, None, "keeps a copy: {keeps_a_copy}");

        let restored = SESSIONS.restore::<u32>(&s.ours, &s.cipher, "a").await;
        assert_eq!(restored.is_ok(), keeps_a_copy);
    }
}

/// Its tombstone names no version, so all that says whether the delete is still
/// owed is whether something is there.
#[tokio::test]
async fn a_pending_delete_is_not_settled_by_a_cached_absence() {
    let dir = tempfile::tempdir().unwrap();
    let s = setup(dir.path());
    created_unseen(&s).await;
    let pending = Tombstone {
        deleted_at_ms: 1,
        purge_state: PurgeState::Pending,
        restore_etag: None,
    };
    put_json(s.theirs.as_ref(), "sessions/.deleted/a.json", &pending, None, &s.cipher)
        .await
        .unwrap();

    assert!(!SESSIONS.retry_pending_purge(&s.ours, &s.cipher, "a").await.unwrap());
    assert_eq!(stored(&s).await, Some(1));
}

/// Stores `value` in `a` from the other process, and returns its etag.
async fn overwrite(s: &Setup, value: u32) -> String {
    let theirs = s.theirs.as_ref();
    let (_, etag) = SESSIONS.get::<u32>(theirs, &s.cipher, "a").await.unwrap();
    let cas = SESSIONS.put(theirs, &s.cipher, "a", &value, etag.as_deref()).await;
    assert_eq!(cas.unwrap(), Cas::Ok);
    theirs.get("sessions/a.json").await.unwrap().1.unwrap()
}

/// The etag may come from anywhere, a client's `If-Match` say, so it can be
/// newer than what this process has cached.
#[tokio::test]
async fn an_overwrite_archives_the_value_another_process_wrote() {
    let dir = tempfile::tempdir().unwrap();
    let s = setup(dir.path());
    overwrite(&s, 1).await;
    SESSIONS.get::<u32>(&s.ours, &s.cipher, "a").await.unwrap();
    let etag = overwrite(&s, 2).await;
    let cached = SESSIONS.get::<u32>(&s.ours, &s.cipher, "a").await.unwrap().0;
    assert_eq!(cached, Some(1), "the caches are in play");

    let cas = SESSIONS
        .put_versioned(&s.ours, &s.cipher, "a", &3u32, Some(&etag))
        .await
        .unwrap();
    assert_eq!(cas, Cas::Ok);
    assert_eq!(stored(&s).await, Some(3));
    let replaced = SESSIONS
        .get_version::<u32>(s.theirs.as_ref(), &s.cipher, "a", &etag)
        .await;
    assert_eq!(replaced.unwrap(), Some(2));
}
