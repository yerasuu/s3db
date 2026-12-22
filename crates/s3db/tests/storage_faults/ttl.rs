use crate::faulty::{Fault, Faulty, Op};
use s3db::ttl::{expire_due, expiry_of, set_expiry};
use s3db::{Backend, Cas, Cipher, Collection, ExpiryConfig, ExpiryReport, list_all_keys};
use std::sync::Arc;
use std::time::Duration;

const SESSIONS: Collection = Collection::new("sessions");
const ENTRY: &str = "sessions/a.json";
const DEADLINE: &str = "sessions/.expiry-at/a.json";
const HARD: ExpiryConfig = ExpiryConfig { soft: false };
const SOFT: ExpiryConfig = ExpiryConfig { soft: true };

async fn put(backend: &Faulty, cipher: &Cipher, name: &str, value: u32) {
    let cas = SESSIONS.put(backend, cipher, name, &value, None).await.unwrap();
    assert_eq!(cas, Cas::Ok);
}

async fn value(backend: &Faulty, cipher: &Cipher, name: &str) -> Option<u32> {
    SESSIONS.get(backend, cipher, name).await.unwrap().0
}

async fn sweep(backend: &Faulty, cipher: &Cipher, config: &ExpiryConfig) -> anyhow::Result<ExpiryReport> {
    expire_due(backend, cipher, &SESSIONS, 2_000, config).await
}

/// `a` holds 1 and is due.
async fn due_entry(root: &std::path::Path) -> (Arc<Faulty>, Arc<Cipher>) {
    let (backend, cipher) = Faulty::new(root);
    put(&backend, &cipher, "a", 1).await;
    set_expiry(backend.as_ref(), &cipher, &SESSIONS, "a", 1_000)
        .await
        .unwrap();
    (backend, cipher)
}

async fn assert_expires_now(backend: &Faulty, cipher: &Cipher, config: &ExpiryConfig) {
    assert_eq!(sweep(backend, cipher, config).await.unwrap().expired, 1);
    assert_eq!(value(backend, cipher, "a").await, None);
    assert_eq!(expiry_of(backend, cipher, &SESSIONS, "a").await.unwrap(), None);
    let left = list_all_keys(backend, "sessions/.expiry/").await.unwrap();
    assert_eq!(left, Vec::<String>::new());
}

#[tokio::test]
async fn an_expiry_that_failed_halfway_is_finished_by_the_next_sweep() {
    for config in [HARD, SOFT] {
        let faults = [
            (Op::Get, ENTRY, Fault::Fail),
            (Op::DeleteCas, ENTRY, Fault::Fail),
            (Op::DeleteCas, ENTRY, Fault::LandThenFail),
            (Op::DeleteCas, DEADLINE, Fault::Fail),
        ];
        for (op, key, fault) in faults {
            let dir = tempfile::tempdir().unwrap();
            let (backend, cipher) = due_entry(dir.path()).await;
            backend.next(op, key, fault);
            assert!(sweep(&backend, &cipher, &config).await.is_err(), "{op:?} {key}");

            assert_expires_now(&backend, &cipher, &config).await;
        }
    }
}

#[tokio::test]
async fn an_expiry_cancelled_halfway_is_finished_by_the_next_sweep() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = due_entry(dir.path()).await;
    backend.next(Op::DeleteCas, ENTRY, Fault::After(Box::pin(std::future::pending())));
    let cancelled = tokio::time::timeout(Duration::from_secs(1), sweep(&backend, &cipher, &HARD)).await;
    assert!(cancelled.is_err());
    assert_eq!(value(&backend, &cipher, "a").await, Some(1));

    assert_expires_now(&backend, &cipher, &HARD).await;
}

#[tokio::test]
async fn one_entry_failing_does_not_keep_the_others_from_expiring() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = due_entry(dir.path()).await;
    put(&backend, &cipher, "b", 2).await;
    set_expiry(backend.as_ref(), &cipher, &SESSIONS, "b", 1_500)
        .await
        .unwrap();

    backend.next(Op::DeleteCas, ENTRY, Fault::Fail);
    assert!(sweep(&backend, &cipher, &HARD).await.is_err());
    assert_eq!(value(&backend, &cipher, "a").await, Some(1));
    assert_eq!(value(&backend, &cipher, "b").await, None);
}

/// Losing the claim to another sweep says nothing about that sweep finishing,
/// so the due marker that lets a later one take over has to stay.
#[tokio::test]
async fn losing_the_claim_to_a_sweep_that_dies_keeps_the_entry_due() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = due_entry(dir.path()).await;
    let (other, other_cipher) = (Arc::clone(&backend), Arc::clone(&cipher));
    let dies = async move {
        other.next(Op::DeleteCas, ENTRY, Fault::Fail);
        assert!(sweep(&other, &other_cipher, &HARD).await.is_err());
    };
    backend.next(Op::Put, DEADLINE, Fault::After(Box::pin(dies)));

    assert_eq!(sweep(&backend, &cipher, &HARD).await.unwrap(), ExpiryReport::default());
    assert_expires_now(&backend, &cipher, &HARD).await;
}

/// Two sweeps hold the same claim; one finishes and the name is used again
/// before the other gets to delete.
#[tokio::test]
async fn an_entry_created_after_its_predecessor_expired_survives_a_slower_sweep() {
    for config in [HARD, SOFT] {
        let dir = tempfile::tempdir().unwrap();
        let (backend, cipher) = due_entry(dir.path()).await;
        let (other, other_cipher) = (Arc::clone(&backend), Arc::clone(&cipher));
        let finishes = async move {
            assert_eq!(sweep(&other, &other_cipher, &config).await.unwrap().expired, 1);
            put(&other, &other_cipher, "a", 2).await;
        };
        backend.next(Op::Get, ENTRY, Fault::After(Box::pin(finishes)));

        assert_eq!(sweep(&backend, &cipher, &config).await.unwrap().expired, 0);
        assert_eq!(value(&backend, &cipher, "a").await, Some(2));
    }
}

/// `u64::MAX` is what a "never" deadline saturates to, and also how a sweep
/// marks an entry it is deleting.
#[tokio::test]
async fn a_deadline_of_never_is_not_taken_for_an_unfinished_expiry() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = due_entry(dir.path()).await;
    let old_marker = list_all_keys(backend.as_ref(), "sessions/.expiry/").await.unwrap();
    let (body, _) = backend.get(&old_marker[0]).await.unwrap();
    set_expiry(backend.as_ref(), &cipher, &SESSIONS, "a", u64::MAX)
        .await
        .unwrap();
    // The superseded marker is dropped best-effort; here that didn't land.
    backend.put_cas(&old_marker[0], body, None).await.unwrap();

    let report = sweep(&backend, &cipher, &HARD).await.unwrap();
    assert_eq!((report.expired, report.stale_markers), (0, 1));
    assert_eq!(value(&backend, &cipher, "a").await, Some(1));
}
