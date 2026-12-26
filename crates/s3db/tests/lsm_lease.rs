//! A writer lease taken over between two of its holder's requests stays with
//! whoever took it, and one nobody took stays with its holder.

use anyhow::{Result, bail};
use s3db::ErrorKind;
use s3db::lsm::WriterLease;
use s3db::{
    Acknowledge, Backend, Cas, Cipher, DeleteOutcome, LocalBackend, LocalEngine, LocalParams, RequestCache, Table,
    TableConfig, WriterAccess,
};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;
use tokio::sync::Semaphore;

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
/// of it.
#[derive(Debug)]
struct Overtaken {
    inner: Arc<dyn Backend>,
    taker: &'static str,
    after_next_write: AtomicBool,
    /// What becomes of the write after which the next read fails.
    next_write: Mutex<Option<Interrupted>>,
    fail_next_read: AtomicBool,
    /// SSTable uploads say they arrived and wait to be let go.
    hold_uploads: AtomicBool,
    arrived: Semaphore,
    let_go: Semaphore,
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
            inner: Arc::new(LocalBackend::new(&LocalParams::new(
                dir.to_string_lossy().into_owned(),
                LocalEngine::Files,
            ))),
            taker,
            after_next_write: AtomicBool::new(false),
            next_write: Mutex::new(None),
            fail_next_read: AtomicBool::new(false),
            hold_uploads: AtomicBool::new(false),
            arrived: Semaphore::new(0),
            let_go: Semaphore::new(0),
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
        self.inner.get(key).await
    }

    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        if key.ends_with(".sst") && self.hold_uploads.load(Ordering::SeqCst) {
            self.arrived.add_permits(1);
            self.let_go.acquire().await.unwrap().forget();
        }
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

/// Not even one with its own id, as a restarted process has: a third one would
/// acquire it at once, next to a holder that is alive.
#[tokio::test]
async fn releasing_leaves_a_lease_someone_took_over() {
    for taker in TAKERS {
        let dir = tempfile::tempdir().unwrap();
        let backend = Overtaken::new(dir.path(), taker);
        let lease = backend.acquire(EXPIRED).await.unwrap();
        backend.take_over().await;
        lease.release(&backend, &cipher()).await;
        assert_eq!(
            backend.holder().await.as_deref(),
            Some(taker),
            "released someone else's"
        );
    }
}

#[tokio::test]
async fn releasing_after_an_interrupted_renewal_frees_the_lease() {
    for interrupted in [Interrupted::Unread, Interrupted::ReportedFailed, Interrupted::Lost] {
        let dir = tempfile::tempdir().unwrap();
        let backend = Overtaken::new(dir.path(), "nobody");
        let mut lease = backend.acquire(TTL).await.unwrap();
        *backend.next_write.lock().unwrap() = Some(interrupted);
        assert!(lease.renew(&backend, &cipher()).await.is_err());
        lease.release(&backend, &cipher()).await;
        assert_eq!(backend.holder().await, None, "{interrupted:?}");
    }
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

/// The cache saw another holder's lease, or none, before it changed behind it.
#[tokio::test]
async fn a_lease_is_acquired_through_a_cache_that_holds_an_older_one() {
    for held_when_cached in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let backend = Arc::new(Overtaken::new(dir.path(), "nobody"));
        let cache = RequestCache::new(backend.clone());
        let other = async || {
            WriterLease::acquire(backend.as_ref(), &cipher(), "t", "other", TTL)
                .await
                .unwrap()
        };
        let lease = if held_when_cached {
            let lease = other().await;
            cache.get("t/WRITER-LEASE.json").await.unwrap();
            lease
        } else {
            assert!(cache.get("t/WRITER-LEASE.json").await.unwrap().1.is_none());
            other().await
        };
        lease.release(backend.as_ref(), &cipher()).await;

        WriterLease::acquire(&cache, &cipher(), "t", "first", TTL)
            .await
            .unwrap_or_else(|e| panic!("held when cached: {held_when_cached}: {e:#}"));
        assert_eq!(backend.holder().await.as_deref(), Some("first"));
    }
}

#[tokio::test]
async fn the_holder_reported_through_a_cache_is_the_current_one() {
    let dir = tempfile::tempdir().unwrap();
    let backend = Arc::new(Overtaken::new(dir.path(), "second"));
    let cache = RequestCache::new(backend.clone());
    let _lease = backend.acquire(EXPIRED).await.unwrap();
    let holder = async || {
        let current = WriterLease::current(&cache, &cipher(), "t").await.unwrap();
        current.map(|record| record.holder_id)
    };
    assert_eq!(holder().await.as_deref(), Some("first"));
    backend.take_over().await;
    assert_eq!(holder().await.as_deref(), Some("second"));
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
        // The interrupted renewal may fail; the next ones must not.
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

/// A copy renewed on its own leaves the table with the stale one. Stops
/// compiling, for want of which impl to take, if the lease becomes `Clone`.
#[test]
fn a_lease_cannot_be_cloned() {
    struct AnyType;
    struct Clones;
    trait NotClone<Which> {
        fn check() {}
    }
    impl<T> NotClone<AnyType> for T {}
    impl<T: Clone> NotClone<Clones> for T {}
    <WriterLease as NotClone<_>>::check();
}

/// It would leave the table unguarded while looking guarded.
#[tokio::test]
async fn a_lease_for_another_table_is_refused_when_opening() {
    let dir = tempfile::tempdir().unwrap();
    let backend = Arc::new(Overtaken::new(dir.path(), "nobody"));
    let wal = dir.path().join("t.wal");
    let config = |root: &str| TableConfig::new(backend.clone(), cipher(), root, wal.clone());

    let lease = backend.acquire(TTL).await.unwrap();
    let opened = Table::open(config("other"), WriterAccess::Leased(lease), Acknowledge::InLocalLog).await;
    let error = opened.err().expect("opened with a lease for another table").to_string();
    assert!(error.contains("another table"), "{error}");
    assert!(!wal.exists());

    // Refusing it took the lease with it, and its holder is given it again.
    let lease = backend.acquire(TTL).await.unwrap();
    let table = Table::open(config("t"), WriterAccess::Leased(lease), Acknowledge::InLocalLog)
        .await
        .unwrap();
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

async fn leased_table(backend: &Arc<Overtaken>, dir: &Path) -> Table {
    let lease = backend.acquire(TTL).await.unwrap();
    let config = TableConfig::new(backend.clone(), cipher(), "t", dir.join("t.wal"));
    Table::open(config, WriterAccess::Leased(lease), Acknowledge::InLocalLog)
        .await
        .unwrap()
}

/// Its last renewal is still recent by its own clock, which is no reason to go
/// on once the bucket said that the table is someone else's. The taker has the
/// same id: that one gets a live lease at once.
#[tokio::test]
async fn a_table_told_its_lease_is_lost_stops_writing() {
    let dir = tempfile::tempdir().unwrap();
    let backend = Arc::new(Overtaken::new(dir.path(), "first"));
    let table = leased_table(&backend, dir.path()).await;
    table.put(b"k".to_vec(), b"v".to_vec()).await.unwrap();
    backend.take_over().await;

    let error = table.renew_lease().await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Conflict, "{:#}", error);
    let error = error.to_string();
    assert!(error.contains("lease lost"), "{error}");
    let refused = [
        table.put(b"k".to_vec(), b"w".to_vec()).await,
        table.delete(b"k".to_vec()).await,
        table.flush().await.map(|_| ()),
        table.compact().await.map(|_| ()),
        table.renew_lease().await,
    ];
    for answer in refused {
        let error = answer.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Conflict, "{:#}", error);
        let error = error.to_string();
        assert!(error.contains("lost"), "{error}");
    }
    assert!(backend.list_prefix("t/sst/").await.unwrap().is_empty());
}

#[tokio::test]
async fn a_flush_does_not_publish_once_its_lease_is_lost() {
    let dir = tempfile::tempdir().unwrap();
    let backend = Arc::new(Overtaken::new(dir.path(), "second"));
    let table = leased_table(&backend, dir.path()).await;
    table.put(b"k".to_vec(), b"v".to_vec()).await.unwrap();
    backend.hold_uploads.store(true, Ordering::SeqCst);

    let losing_the_lease = async {
        backend.arrived.acquire().await.unwrap().forget();
        backend
            .inner
            .delete("t/WRITER-LEASE.json")
            .await
            .unwrap()
            .ensure_complete()
            .unwrap();
        backend.take_over().await;
        table.renew_lease().await.unwrap_err();
        backend.let_go.add_permits(1);
    };
    let (flushed, ()) = tokio::join!(table.flush(), losing_the_lease);
    assert!(flushed.is_err(), "published after losing the lease");
    let reader = TableConfig::new(backend.clone(), cipher(), "t", dir.path().join("none.wal"));
    let reader = Table::open_read_only(reader).await.unwrap();
    assert_eq!(reader.get(b"k").await.unwrap(), None);
    // The row is still where the next writer of this log can find it.
    assert_eq!(table.get(b"k").await.unwrap(), Some(b"v".to_vec()));
}

/// Whoever comes next would load a manifest from before that flush.
#[tokio::test]
async fn releasing_waits_for_a_flush_under_way() {
    let dir = tempfile::tempdir().unwrap();
    let backend = Arc::new(Overtaken::new(dir.path(), "second"));
    let table = leased_table(&backend, dir.path()).await;
    table.put(b"k".to_vec(), b"v".to_vec()).await.unwrap();
    backend.hold_uploads.store(true, Ordering::SeqCst);

    let releasing = async {
        backend.arrived.acquire().await.unwrap().forget();
        let release = table.release_lease();
        tokio::pin!(release);
        let early = tokio::time::timeout(Duration::from_millis(100), &mut release).await;
        assert!(early.is_err(), "released in the middle of a flush");
        assert_eq!(backend.holder().await.as_deref(), Some("first"));
        backend.let_go.add_permits(1);
        release.await;
    };
    let (flushed, ()) = tokio::join!(table.flush(), releasing);
    assert!(flushed.unwrap().is_some());
    assert_eq!(backend.holder().await, None);
}

fn unleased(backend: Arc<dyn Backend>, dir: &Path) -> TableConfig {
    TableConfig::new(backend, cipher(), "t", dir.join("single.wal"))
}

async fn refusal(backend: Arc<dyn Backend>, dir: &Path) -> anyhow::Error {
    let opened = Table::open(
        unleased(backend, dir),
        WriterAccess::SingleProcess,
        Acknowledge::InLocalLog,
    )
    .await;
    opened.err().expect("opened as the only writer")
}

/// Saying that no other process writes the table is no reason to believe it
/// while the bucket names one that does.
#[tokio::test]
async fn a_single_process_writer_is_refused_while_a_lease_is_live() {
    let dir = tempfile::tempdir().unwrap();
    let backend = Arc::new(Overtaken::new(dir.path(), "nobody"));
    let _lease = backend.acquire(TTL).await.unwrap();

    let error = refusal(backend.clone(), dir.path()).await;
    assert_eq!(ErrorKind::of(&error), ErrorKind::Conflict, "{error:#}");
    let error = format!("{error:#}");
    assert!(error.contains("first") && error.contains("lease"), "{error}");
    assert!(!dir.path().join("single.wal").exists());
}

/// The cache saw no lease before another process took one.
#[tokio::test]
async fn a_cached_absent_lease_does_not_hide_a_live_one() {
    let dir = tempfile::tempdir().unwrap();
    let backend = Arc::new(Overtaken::new(dir.path(), "nobody"));
    let cache = Arc::new(RequestCache::new(backend.clone()));
    assert!(cache.get("t/WRITER-LEASE.json").await.unwrap().1.is_none());
    let _lease = backend.acquire(TTL).await.unwrap();

    let error = refusal(cache, dir.path()).await;
    let error = format!("{error:#}");
    assert!(error.contains("first"), "{error}");
}

#[tokio::test]
async fn a_single_process_writer_opens_once_no_lease_is_live() {
    for released in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let backend = Arc::new(Overtaken::new(dir.path(), "nobody"));
        let lease = backend.acquire(if released { TTL } else { EXPIRED }).await.unwrap();
        if released {
            lease.release(backend.as_ref(), &cipher()).await;
        } else {
            // Past the millisecond the lease was written in, which still counts.
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let table = Table::open(
            unleased(backend, dir.path()),
            WriterAccess::SingleProcess,
            Acknowledge::InLocalLog,
        )
        .await
        .unwrap_or_else(|e| panic!("released: {released}: {e:#}"));
        table.put(b"k".to_vec(), b"v".to_vec()).await.unwrap();
    }
}

/// Not knowing who holds it is not the same as nobody holding it.
#[tokio::test]
async fn a_single_process_writer_is_refused_when_the_lease_cannot_be_read() {
    let dir = tempfile::tempdir().unwrap();
    let backend = Arc::new(Overtaken::new(dir.path(), "nobody"));
    backend.fail_next_read.store(true, Ordering::SeqCst);
    let error = refusal(backend.clone(), dir.path()).await;
    let error = format!("{error:#}");
    assert!(error.contains("connection reset"), "{error}");

    for damaged in [b"not a lease".to_vec(), Vec::new()] {
        backend
            .inner
            .delete("t/WRITER-LEASE.json")
            .await
            .unwrap()
            .ensure_complete()
            .unwrap();
        assert_eq!(
            backend
                .inner
                .put_cas("t/WRITER-LEASE.json", damaged, None)
                .await
                .unwrap(),
            Cas::Ok
        );
        let error = refusal(backend.clone(), dir.path()).await;
        let error = format!("{error:#}");
        assert!(error.contains("WRITER-LEASE.json"), "{error}");
    }
    assert!(!dir.path().join("single.wal").exists());
}
