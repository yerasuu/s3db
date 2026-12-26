use super::*;
use crate::ErrorKind;
use std::sync::Arc;

fn test_backend(root: &std::path::Path) -> Arc<dyn crate::backend::Backend> {
    Arc::new(crate::local::test_support::files_backend(root))
}

fn test_cipher() -> Cipher {
    Cipher::derive("test passphrase", &[31u8; crate::cipher::SALT_LEN]).unwrap()
}

/// A lease that stopped being renewed makes its table refuse writes, rather
/// than keep them coming from a process another one has taken over from.
///
/// The renewal reading is backdated instead of slept past: expiry is judged by
/// the wall clock, and a TTL short enough to sleep through can also lapse
/// between a renewal and the write after it on a busy machine.
#[tokio::test]
async fn a_locally_expired_lease_stops_the_writes() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = (test_backend(dir.path()), test_cipher());
    let ttl = Duration::from_secs(3600);
    let mut lease = WriterLease::acquire(backend.as_ref(), &cipher, "rows", "writer-a", ttl)
        .await
        .unwrap();
    lease.renewed_at_ms -= u64::try_from(ttl.as_millis()).unwrap() + 1;
    let config = crate::lsm::TableConfig::new(backend, cipher, "rows", dir.path().join("t.wal"));
    let table = crate::lsm::Table::open(config, WriterAccess::Leased(lease), crate::lsm::Acknowledge::InLocalLog)
        .await
        .unwrap();

    let err = table.put(b"k".to_vec(), b"v".to_vec()).await.unwrap_err();

    assert_eq!(ErrorKind::of(&err), ErrorKind::Conflict, "{:#}", err);
    assert!(err.to_string().contains("expired locally"), "{err}");
    assert!(err.to_string().contains("writer-a"), "{err}");
    // Renewing brings it back, which is what a renewal timer is for.
    table.renew_lease().await.unwrap();
    assert!(
        table.put(b"k".to_vec(), b"v".to_vec()).await.is_ok(),
        "a renewed lease must accept writes again"
    );
}
