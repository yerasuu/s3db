//! A writer lease taken over between two of its holder's requests stays with
//! whoever took it, and one nobody took stays with its holder.

use anyhow::{Result, bail};
use s3db::lsm::WriterLease;
use s3db::{
    Backend, Cas, Cipher, DeleteOutcome, LocalBackend, LocalEngine, LocalParams, RequestCache, Table, TableConfig,
};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

/// Gone by the time anyone else looks, as it is for a process whose clock runs
/// ahead of the holder's.
const EXPIRED: Duration = Duration::ZERO;
const TTL: Duration = Duration::from_secs(60);

/// Derived once: that takes longer than everything else here.
fn cipher() -> Cipher {
    static CIPHER: LazyLock<Cipher> = LazyLock::new(|| Cipher::derive("lsm lease passphrase", &[4u8; 16]).unwrap());
    CIPHER.clone()
}

/// Has a process called `taker` take the lease over right after the next write
/// or read of it.
#[derive(Debug)]
struct Overtaken {
    inner: Arc<dyn Backend>,
    taker: &'static str,
    after_next_write: AtomicBool,
    after_next_read: AtomicBool,
    /// What becomes of the write after which the next read fails.
    next_write: Mutex<Option<Interrupted>>,
    fail_next_read: AtomicBool,
    /// As in a driver from before `delete_cas` existed.
    without_delete_cas: bool,
}

/// How a renewal can stop halfway without anybody else taking the lease.
#[derive(Debug, Clone, Copy)]
enum Interrupted {
    /// Stored, but its etag can't be read back.
    Unread,
    /// Stored, but reported as failed.
    ReportedFailed,
    /// Stored, but a retry of it finds it already there.
    ReportedConflict,
    /// Never stored.
    Lost,
}

impl Overtaken {
    #[allow(deprecated)]
    fn new(dir: &Path, taker: &'static str) -> Self {
        Overtaken {
            inner: Arc::new(LocalBackend::new(&LocalParams {
                bucket: dir.to_string_lossy().into_owned(),
                engine: LocalEngine::Files,
            })),
            taker,
            after_next_write: AtomicBool::new(false),
            after_next_read: AtomicBool::new(false),
            next_write: Mutex::new(None),
            fail_next_read: AtomicBool::new(false),
            without_delete_cas: false,
        }
    }

    async fn take_over(&self) {
        // Past the millisecond the lease was written in, which still counts.
        tokio::time::sleep(Duration::from_millis(5)).await;
        WriterLease::acquire(self.inner.as_ref(), &cipher(), "t", self.taker, TTL)
            .await
            .unwrap();
    }

    async fn acquire(&self, ttl: Duration) -> Result<WriterLease> {
        WriterLease::acquire(self, &cipher(), "t", "first", ttl).await
    }

    async fn holder(&self) -> Option<String> {
        let current = WriterLease::current(self.inner.as_ref(), &cipher(), "t").await.unwrap();
        current.map(|record| record.holder_id)
    }
}

#[async_trait::async_trait]
impl Backend for Overtaken {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        if self.fail_next_read.swap(false, Ordering::SeqCst) {
            bail!("connection reset");
        }
        let answer = self.inner.get(key).await;
        if self.after_next_read.swap(false, Ordering::SeqCst) {
            self.take_over().await;
        }
        answer
    }

    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        let interrupted = self.next_write.lock().unwrap().take();
        if matches!(interrupted, Some(Interrupted::Lost)) {
            bail!("connection reset");
        }
        let answer = self.inner.put_cas(key, body, expected_etag).await;
        if self.after_next_write.swap(false, Ordering::SeqCst) {
            self.take_over().await;
        }
        match interrupted {
            Some(Interrupted::ReportedFailed) => bail!("connection reset"),
            Some(Interrupted::ReportedConflict) => return Ok(Cas::Conflict),
            Some(Interrupted::Unread) => self.fail_next_read.store(true, Ordering::SeqCst),
            _ => {}
        }
        answer
    }

    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        self.inner.delete(key).await
    }

    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        self.inner.delete_many(keys).await
    }

    async fn delete_cas(&self, key: &str, expected_etag: &str) -> Result<Cas> {
        if self.without_delete_cas {
            bail!("no conditional delete");
        }
        self.inner.delete_cas(key, expected_etag).await
    }

    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        self.inner.list_prefix(prefix).await
    }

    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.inner.get_range(key, offset, len).await
    }

    #[cfg(feature = "streaming")]
    async fn put_stream(&self, key: &str, source: &Path) -> Result<()> {
        self.inner.put_stream(key, source).await
    }

    #[cfg(feature = "streaming")]
    async fn get_stream(&self, key: &str, dest: &Path) -> Result<()> {
        self.inner.get_stream(key, dest).await
    }
}

/// The second name is a restarted process, or one configured like the first.
const TAKERS: [&str; 2] = ["second", "first"];

#[tokio::test]
async fn a_lease_taken_over_while_being_acquired_is_not_acquired() {
    for taker in TAKERS {
        let dir = tempfile::tempdir().unwrap();
        let backend = Overtaken::new(dir.path(), taker);
        backend.after_next_write.store(true, Ordering::SeqCst);
        assert!(backend.acquire(EXPIRED).await.is_err(), "two holders, taken by {taker}");
        assert_eq!(backend.holder().await.as_deref(), Some(taker));
    }
}

#[tokio::test]
async fn a_lease_taken_over_while_being_renewed_is_lost_for_good() {
    for taker in TAKERS {
        let dir = tempfile::tempdir().unwrap();
        let backend = Overtaken::new(dir.path(), taker);
        let mut lease = backend.acquire(EXPIRED).await.unwrap();
        backend.after_next_write.store(true, Ordering::SeqCst);
        let error = lease.renew(&backend, &cipher()).await.unwrap_err().to_string();
        assert!(error.contains("lease lost"), "{error}");
        assert!(lease.renew(&backend, &cipher()).await.is_err(), "renewed over {taker}");
        assert_eq!(backend.holder().await.as_deref(), Some(taker));
    }
}

#[tokio::test]
async fn releasing_does_not_delete_a_lease_taken_over_meanwhile() {
    let dir = tempfile::tempdir().unwrap();
    let backend = Overtaken::new(dir.path(), "second");
    let lease = backend.acquire(EXPIRED).await.unwrap();
    backend.after_next_read.store(true, Ordering::SeqCst);
    lease.release(&backend, &cipher()).await;
    assert_eq!(backend.holder().await.as_deref(), Some("second"));
}

/// The cache remembers the lease from before a renewal that went around it.
#[tokio::test]
async fn a_lease_is_released_through_a_cache_that_holds_an_older_one() {
    let dir = tempfile::tempdir().unwrap();
    let backend = Arc::new(Overtaken::new(dir.path(), "nobody"));
    let cache = RequestCache::new(backend.clone());
    let mut lease = WriterLease::acquire(&cache, &cipher(), "t", "first", TTL)
        .await
        .unwrap();
    lease.renew(backend.as_ref(), &cipher()).await.unwrap();
    lease.release(&cache, &cipher()).await;
    assert_eq!(backend.holder().await, None);
}

#[tokio::test]
async fn an_undisputed_lease_is_renewed_and_released() {
    let dir = tempfile::tempdir().unwrap();
    let backend = Overtaken::new(dir.path(), "nobody");
    let mut lease = backend.acquire(TTL).await.unwrap();
    for _ in 0..2 {
        lease.renew(&backend, &cipher()).await.unwrap();
    }
    assert_eq!(backend.holder().await.as_deref(), Some("first"));
    lease.release(&backend, &cipher()).await;
    assert_eq!(backend.holder().await, None);
}

#[tokio::test]
async fn a_renewal_interrupted_halfway_does_not_lose_the_lease() {
    for interrupted in [
        Interrupted::Unread,
        Interrupted::ReportedFailed,
        Interrupted::ReportedConflict,
        Interrupted::Lost,
    ] {
        let dir = tempfile::tempdir().unwrap();
        let backend = Overtaken::new(dir.path(), "nobody");
        let mut lease = backend.acquire(TTL).await.unwrap();
        *backend.next_write.lock().unwrap() = Some(interrupted);
        let _ = lease.renew(&backend, &cipher()).await;
        for _ in 0..2 {
            let renewed = lease.renew(&backend, &cipher()).await;
            renewed.unwrap_or_else(|e| panic!("{interrupted:?}: {e:#}"));
        }
        assert_eq!(backend.holder().await.as_deref(), Some("first"), "{interrupted:?}");
    }
}

/// Not knowing whether a renewal landed is no reason to renew over a holder
/// that took the lease since.
#[tokio::test]
async fn a_lease_taken_over_after_an_interrupted_renewal_is_lost() {
    for taker in TAKERS {
        for interrupted in [Interrupted::Unread, Interrupted::ReportedFailed, Interrupted::Lost] {
            let dir = tempfile::tempdir().unwrap();
            let backend = Overtaken::new(dir.path(), taker);
            let mut lease = backend.acquire(EXPIRED).await.unwrap();
            *backend.next_write.lock().unwrap() = Some(interrupted);
            assert!(lease.renew(&backend, &cipher()).await.is_err());
            backend.take_over().await;
            for _ in 0..2 {
                let error = lease.renew(&backend, &cipher()).await.unwrap_err().to_string();
                assert!(error.contains("lease lost"), "{interrupted:?}: {error}");
            }
            assert_eq!(backend.holder().await.as_deref(), Some(taker), "{interrupted:?}");
        }
    }
}

#[tokio::test]
async fn a_backend_without_a_conditional_delete_releases_the_lease_too() {
    let dir = tempfile::tempdir().unwrap();
    let mut backend = Overtaken::new(dir.path(), "second");
    backend.without_delete_cas = true;
    let lease = backend.acquire(TTL).await.unwrap();
    lease.release(&backend, &cipher()).await;
    assert_eq!(backend.holder().await, None);
    WriterLease::acquire(&backend, &cipher(), "t", "other", TTL)
        .await
        .unwrap();
    assert_eq!(backend.holder().await.as_deref(), Some("other"));

    let dir = tempfile::tempdir().unwrap();
    let mut backend = Overtaken::new(dir.path(), "second");
    backend.without_delete_cas = true;
    let lease = backend.acquire(EXPIRED).await.unwrap();
    backend.after_next_read.store(true, Ordering::SeqCst);
    lease.release(&backend, &cipher()).await;
    assert_eq!(
        backend.holder().await.as_deref(),
        Some("second"),
        "released someone else's"
    );
}

/// It would leave the table unguarded while looking guarded.
#[tokio::test]
async fn a_lease_for_another_table_is_refused_when_opening() {
    let dir = tempfile::tempdir().unwrap();
    let backend = Arc::new(Overtaken::new(dir.path(), "nobody"));
    let wal = dir.path().join("t.wal");
    let config = |root: &str| TableConfig::new(backend.clone(), cipher(), root, wal.clone());

    let lease = backend.acquire(TTL).await.unwrap();
    let opened = Table::open(config("other").with_writer_lease(lease.clone())).await;
    let error = opened.err().expect("opened with a lease for another table").to_string();
    assert!(error.contains("another table"), "{error}");
    assert!(!wal.exists());

    let table = Table::open(config("t").with_writer_lease(lease)).await.unwrap();
    table.put(b"k".to_vec(), b"v".to_vec()).await.unwrap();
}

#[tokio::test]
async fn renewing_a_lease_keeps_the_time_it_was_acquired_at() {
    let dir = tempfile::tempdir().unwrap();
    let backend = Overtaken::new(dir.path(), "nobody");
    let stored = async || {
        let current = WriterLease::current(&backend, &cipher(), "t").await.unwrap();
        current.unwrap()
    };
    let mut lease = backend.acquire(TTL).await.unwrap();
    let acquired = stored().await;
    for _ in 0..2 {
        tokio::time::sleep(Duration::from_millis(5)).await;
        lease.renew(&backend, &cipher()).await.unwrap();
    }
    let renewed = stored().await;
    assert_eq!(renewed.acquired_at_ms, acquired.acquired_at_ms);
    assert!(renewed.renewed_at_ms > acquired.renewed_at_ms);
}
