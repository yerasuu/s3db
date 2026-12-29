//! A log only replays into the table it left: not over rows another log
//! published since, and never less than what it still owes after a crash.

use anyhow::{Result, bail};
mod forged_log;

use s3db::lsm::{Acknowledge, WriterAccess, WriterLease};
use s3db::payload::put_json;
use s3db::{
    Backend, Cas, Cipher, DeleteOutcome, ErrorKind, LocalBackend, LocalEngine, LocalParams, Table, TableConfig,
};
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

const MANIFEST: &str = "t/MANIFEST.json";

/// Derived once: that takes longer than everything else here.
fn cipher() -> Cipher {
    static CIPHER: LazyLock<Cipher> =
        LazyLock::new(|| Cipher::derive("lsm generations passphrase", &[8u8; 16]).unwrap());
    CIPHER.clone()
}

/// How the next write of the manifest fails.
#[derive(Debug, Clone, Copy)]
enum Fault {
    Refused,
    /// It landed, and nobody hears about it.
    ReplyLost,
}

#[derive(Debug)]
struct Bucket {
    inner: LocalBackend,
    next_manifest_write: Mutex<Option<Fault>>,
}

impl Bucket {
    #[allow(deprecated)]
    fn new(dir: &Path) -> Arc<Self> {
        Arc::new(Bucket {
            inner: LocalBackend::new(&LocalParams::new(
                dir.join("bucket").to_string_lossy().into_owned(),
                LocalEngine::Files,
            )),
            next_manifest_write: Mutex::new(None),
        })
    }
}

#[async_trait::async_trait]
impl Backend for Bucket {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.inner.get(key).await
    }

    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        let fault = (key == MANIFEST)
            .then(|| self.next_manifest_write.lock().unwrap().take())
            .flatten();
        match fault {
            None => self.inner.put_cas(key, body, expected_etag).await,
            Some(Fault::Refused) => bail!("connection refused"),
            Some(Fault::ReplyLost) => {
                assert_eq!(self.inner.put_cas(key, body, expected_etag).await?, Cas::Ok);
                bail!("connection reset")
            }
        }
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

/// A host with its own disk, on a bucket it may share with others.
struct Host {
    bucket: Arc<Bucket>,
    wal: PathBuf,
}

impl Host {
    fn new(bucket: &Arc<Bucket>, dir: &Path, name: &str) -> Self {
        Host {
            bucket: bucket.clone(),
            wal: dir.join(format!("{name}.wal")),
        }
    }

    fn config(&self) -> TableConfig {
        TableConfig::new(self.bucket.clone(), cipher(), "t", self.wal.clone())
    }

    async fn open(&self) -> Table {
        Table::open(self.config(), WriterAccess::SingleProcess, Acknowledge::InLocalLog)
            .await
            .unwrap()
    }

    async fn refusal(&self) -> String {
        let refused = Table::open(self.config(), WriterAccess::SingleProcess, Acknowledge::InLocalLog)
            .await
            .err();
        format!("{:#}", refused.expect("replayed the log"))
    }
}

async fn put(table: &Table, key: &str, value: &str) {
    table.put(key.into(), value.into()).await.unwrap();
}

async fn publish(table: &Table, key: &str, value: &str) {
    put(table, key, value).await;
    table.flush().await.unwrap().unwrap();
}

async fn get(table: &Table, key: &str) -> Option<String> {
    let value = table.get(key.as_bytes()).await.unwrap();
    value.map(|bytes| String::from_utf8(bytes).unwrap())
}

#[tokio::test]
async fn a_log_restored_from_before_a_flush_is_refused_and_left_alone() {
    let dir = tempfile::tempdir().unwrap();
    let host = Host::new(&Bucket::new(dir.path()), dir.path(), "a");
    let table = host.open().await;
    put(&table, "k", "v1").await;
    let snapshot = std::fs::read(&host.wal).unwrap();
    publish(&table, "k", "v2").await;
    drop(table);

    std::fs::write(&host.wal, &snapshot).unwrap();
    assert_replaced(Table::open(host.config(), WriterAccess::SingleProcess, Acknowledge::InLocalLog).await);
    let error = host.refusal().await;
    assert!(error.contains("a.wal"), "{error}");
    assert_eq!(std::fs::read(&host.wal).unwrap(), snapshot);

    // What the error says to do.
    std::fs::rename(&host.wal, dir.path().join("aside")).unwrap();
    assert_eq!(get(&host.open().await, "k").await.as_deref(), Some("v2"));
}

#[tokio::test]
async fn the_log_of_a_writer_that_comes_back_after_another_one_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let bucket = Bucket::new(dir.path());
    let (a, b) = (Host::new(&bucket, dir.path(), "a"), Host::new(&bucket, dir.path(), "b"));
    let table = a.open().await;
    publish(&table, "other", "row").await;
    put(&table, "k", "v1").await;
    drop(table);

    let table = b.open().await;
    publish(&table, "k", "v2").await;
    table.delete(b"k".to_vec()).await.unwrap();
    table.flush().await.unwrap().unwrap();
    a.refusal().await;
    assert_eq!(get(&table, "k").await, None);
}

/// Both count their flush as the one after the same manifest.
#[tokio::test]
async fn a_log_whose_flush_never_landed_is_refused_once_another_one_did() {
    let dir = tempfile::tempdir().unwrap();
    let bucket = Bucket::new(dir.path());
    let (a, b) = (Host::new(&bucket, dir.path(), "a"), Host::new(&bucket, dir.path(), "b"));
    let table = a.open().await;
    put(&table, "k", "v1").await;
    *bucket.next_manifest_write.lock().unwrap() = Some(Fault::Refused);
    table.flush().await.unwrap_err();
    drop(table);

    publish(&b.open().await, "k", "v2").await;
    a.refusal().await;
}

#[tokio::test]
async fn a_log_with_nothing_left_to_publish_goes_on_after_another_writer() {
    let dir = tempfile::tempdir().unwrap();
    let bucket = Bucket::new(dir.path());
    let (a, b) = (Host::new(&bucket, dir.path(), "a"), Host::new(&bucket, dir.path(), "b"));
    publish(&a.open().await, "k", "v1").await;
    publish(&b.open().await, "k", "v2").await;

    let table = a.open().await;
    put(&table, "k", "v3").await;
    drop(table);
    let table = a.open().await;
    assert_eq!(get(&table, "k").await.as_deref(), Some("v3"));
    table.flush().await.unwrap().unwrap();
    assert_eq!(get(&b.open().await, "k").await.as_deref(), Some("v3"));
}

/// The manifest moved on, but it was this log that moved it.
#[tokio::test]
async fn a_process_that_dies_around_its_flush_gets_every_row_back() {
    for leased in [false, true] {
        dies_around_its_flush(leased).await;
    }
}

async fn dies_around_its_flush(leased: bool) {
    for faults in [
        vec![Fault::Refused],
        vec![Fault::ReplyLost],
        vec![Fault::Refused, Fault::Refused],
        vec![Fault::ReplyLost, Fault::Refused],
        vec![Fault::ReplyLost, Fault::ReplyLost],
        vec![Fault::Refused, Fault::ReplyLost],
    ] {
        let dir = tempfile::tempdir().unwrap();
        let bucket = Bucket::new(dir.path());
        let host = Host::new(&bucket, dir.path(), "a");
        let open = async || match leased {
            true => host.open_as("a").await.unwrap(),
            false => host.open().await,
        };
        let table = open().await;
        publish(&table, "first", "published").await;
        put(&table, "k", "v0").await;
        for (i, fault) in faults.iter().enumerate() {
            *bucket.next_manifest_write.lock().unwrap() = Some(*fault);
            table.flush().await.unwrap_err();
            put(&table, "k", &format!("v{}", i + 1)).await;
        }
        drop(table);

        let newest = format!("v{}", faults.len());
        for _ in 0..2 {
            let table = open().await;
            assert_eq!(get(&table, "k").await.as_deref(), Some(newest.as_str()), "{faults:?}");
            assert_eq!(get(&table, "first").await.as_deref(), Some("published"), "{faults:?}");
        }
        let table = open().await;
        publish(&table, "last", "v").await;
        drop(table);
        assert_eq!(get(&open().await, "k").await, Some(newest), "{faults:?}");
    }
}

/// Killed after publishing and before removing the log it published.
#[tokio::test]
async fn a_published_log_that_was_not_removed_is_no_obstacle() {
    let dir = tempfile::tempdir().unwrap();
    let host = Host::new(&Bucket::new(dir.path()), dir.path(), "a");
    let table = host.open().await;
    put(&table, "k", "v1").await;
    let published = std::fs::read(&host.wal).unwrap();
    table.flush().await.unwrap().unwrap();
    put(&table, "k", "v2").await;
    drop(table);

    std::fs::write(dir.path().join("a.wal.rotating"), published).unwrap();
    assert_eq!(get(&host.open().await, "k").await.as_deref(), Some("v2"));
}

/// A compaction is not newer data.
#[tokio::test]
async fn a_log_survives_a_compaction_made_since() {
    let dir = tempfile::tempdir().unwrap();
    let bucket = Bucket::new(dir.path());
    let host = Host::new(&bucket, dir.path(), "a");
    let table = host.open().await;
    publish(&table, "a", "v").await;
    publish(&table, "b", "v").await;
    put(&table, "k", "v").await;
    drop(table);
    let report = s3db::compact(bucket.as_ref(), &cipher(), "t", None, 500).await.unwrap();
    assert_eq!(report.sstables_before, 2);
    assert_eq!(get(&host.open().await, "k").await.as_deref(), Some("v"));
}

/// As older versions left it: rows, and nothing on what they follow.
fn unmarked_log(path: &Path) {
    let rows = [(b"k".to_vec(), b"v1".to_vec())];
    std::fs::write(path, forged_log::log_of(&cipher(), "t", &rows)).unwrap();
}

#[tokio::test]
async fn the_log_of_an_older_version_is_replayed_until_the_table_moves_on() {
    let dir = tempfile::tempdir().unwrap();
    let bucket = Bucket::new(dir.path());
    let (a, b) = (Host::new(&bucket, dir.path(), "a"), Host::new(&bucket, dir.path(), "b"));
    unmarked_log(&a.wal);
    unmarked_log(&b.wal);
    let table = a.open().await;
    assert_eq!(get(&table, "k").await.as_deref(), Some("v1"));
    publish(&table, "k", "v2").await;
    b.refusal().await;
}

async fn stored_manifest(bucket: &Bucket) -> Vec<u8> {
    bucket.inner.get(MANIFEST).await.unwrap().0
}

/// What anyone who can write to the bucket can do, without the key.
async fn put_back(bucket: &Bucket, manifest: Vec<u8>) {
    let (_, etag) = bucket.inner.get(MANIFEST).await.unwrap();
    let stored = bucket.inner.put_cas(MANIFEST, manifest, etag.as_deref()).await.unwrap();
    assert_eq!(stored, Cas::Ok);
}

#[tokio::test]
async fn a_writer_refuses_a_manifest_older_than_the_one_it_wrote() {
    let dir = tempfile::tempdir().unwrap();
    let bucket = Bucket::new(dir.path());
    let host = Host::new(&bucket, dir.path(), "a");
    let table = host.open().await;
    publish(&table, "a", "1").await;
    publish(&table, "a", "2").await;
    let old = stored_manifest(&bucket).await;
    table.delete(b"a".to_vec()).await.unwrap();
    publish(&table, "b", "1").await;
    let current = stored_manifest(&bucket).await;

    put_back(&bucket, old.clone()).await;
    put(&table, "c", "1").await;
    let error = table.flush().await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");
    let error = format!("{error:#}");
    assert!(error.contains("older manifest"), "{error}");
    assert!(table.get(b"a").await.is_err());
    assert!(table.scan(None, None).await.is_err());
    assert!(table.compact().await.is_err());
    assert_eq!(stored_manifest(&bucket).await, old, "built on it");

    // Not after a restart either, and the acknowledged row is still in the log.
    drop(table);
    assert!(host.refusal().await.contains("older manifest"));
    put_back(&bucket, current).await;
    let table = host.open().await;
    table.flush().await.unwrap().unwrap();
    assert_eq!(get(&table, "a").await, None);
    assert_eq!(get(&table, "b").await.as_deref(), Some("1"));
    assert_eq!(get(&table, "c").await.as_deref(), Some("1"));
}

/// With no row left in it the log still knows how far the table had got.
#[tokio::test]
async fn an_older_manifest_is_refused_with_an_empty_log_too() {
    let dir = tempfile::tempdir().unwrap();
    let bucket = Bucket::new(dir.path());
    let host = Host::new(&bucket, dir.path(), "a");
    let table = host.open().await;
    publish(&table, "a", "1").await;
    let old = stored_manifest(&bucket).await;
    publish(&table, "a", "2").await;
    drop(table);

    put_back(&bucket, old).await;
    let refused = Table::open(host.config(), WriterAccess::SingleProcess, Acknowledge::InLocalLog).await;
    let error = refused.err().expect("replayed over an older manifest");
    assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");
    assert!(host.refusal().await.contains("older manifest"));
    // For whoever restored that manifest on purpose.
    std::fs::remove_file(&host.wal).unwrap();
    assert_eq!(get(&host.open().await, "a").await.as_deref(), Some("1"));
}

const TTL: Duration = Duration::from_secs(600);

impl Host {
    async fn lease(&self, holder: &str) -> WriterLease {
        WriterLease::acquire(self.bucket.as_ref(), &cipher(), "t", holder, TTL)
            .await
            .unwrap()
    }

    async fn open_as(&self, holder: &str) -> Result<Table> {
        Table::open(
            self.config(),
            WriterAccess::Leased(self.lease(holder).await),
            Acknowledge::InLocalLog,
        )
        .await
    }
}

/// Nothing in the bucket shows the second writer's rows if it never flushed:
/// only that it had the table.
#[tokio::test]
async fn a_log_from_before_another_leaseholder_is_refused() {
    for flushed in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let bucket = Bucket::new(dir.path());
        let (a, b) = (Host::new(&bucket, dir.path(), "a"), Host::new(&bucket, dir.path(), "b"));
        let table = a.open_as("a").await.unwrap();
        put(&table, "k", "old").await;
        table.release_lease().await;
        drop(table);

        let table = b.open_as("b").await.unwrap();
        put(&table, "k", "new").await;
        if flushed {
            table.flush().await.unwrap().unwrap();
        }
        table.release_lease().await;
        drop(table);

        assert_replaced(a.open_as("a").await);
        a.lease("a").await.release(bucket.as_ref(), &cipher()).await;
        let answer = a.open_as("a").await;
        let error = format!("{:#}", answer.err().expect("replayed over the next writer's rows"));
        assert!(error.contains("a.wal"), "{error}");
        a.lease("a").await.release(bucket.as_ref(), &cipher()).await;

        // Having been refused, it doesn't count as a writer in between.
        let table = b.open_as("b").await.unwrap();
        assert_eq!(get(&table, "k").await.as_deref(), Some("new"), "flushed: {flushed}");
    }
}

#[tokio::test]
async fn a_leaseholder_that_restarts_keeps_its_unflushed_rows() {
    let dir = tempfile::tempdir().unwrap();
    let host = Host::new(&Bucket::new(dir.path()), dir.path(), "a");
    let table = host.open_as("a").await.unwrap();
    put(&table, "k", "v").await;
    drop(table);
    // Dies between acquiring the lease and opening the table.
    host.lease("a").await;
    for _ in 0..3 {
        let table = host.open_as("a").await.unwrap();
        assert_eq!(get(&table, "k").await.as_deref(), Some("v"));
        table.renew_lease().await.unwrap();
    }
    let table = host.open_as("a").await.unwrap();
    table.flush().await.unwrap().unwrap();
    assert_eq!(get(&table, "k").await.as_deref(), Some("v"));
}

/// Its lease was taken over by a process with the same id, and its next renewal,
/// which would tell it, hasn't come yet.
#[tokio::test]
async fn a_flush_does_not_go_over_that_of_a_later_leaseholder() {
    let dir = tempfile::tempdir().unwrap();
    let bucket = Bucket::new(dir.path());
    let (a, b) = (Host::new(&bucket, dir.path(), "a"), Host::new(&bucket, dir.path(), "b"));
    let first = a.open_as("same").await.unwrap();
    put(&first, "k", "old").await;
    let second = b.open_as("same").await.unwrap();
    publish(&second, "k", "new").await;

    let error = format!("{:#}", first.flush().await.unwrap_err());
    assert!(error.contains("lost"), "{error}");
    assert_eq!(get(&second, "k").await.as_deref(), Some("new"));
    assert!(first.put(b"k".to_vec(), b"older".to_vec()).await.is_err());
    publish(&second, "k", "newer").await;
}

/// Whoever deletes a stuck lease, or a version that doesn't know about
/// generations, starts them over. The log and the manifest remember.
#[tokio::test]
async fn a_lease_that_starts_over_does_not_lock_the_table() {
    let dir = tempfile::tempdir().unwrap();
    let bucket = Bucket::new(dir.path());
    let (a, b) = (Host::new(&bucket, dir.path(), "a"), Host::new(&bucket, dir.path(), "b"));
    for _ in 0..3 {
        publish(&a.open_as("a").await.unwrap(), "k", "v1").await;
    }
    bucket
        .delete("t/WRITER-LEASE.json")
        .await
        .unwrap()
        .ensure_complete()
        .unwrap();
    let table = b.open_as("b").await.unwrap();
    publish(&table, "k", "v2").await;
    drop(table);
    bucket
        .delete("t/WRITER-LEASE.json")
        .await
        .unwrap()
        .ensure_complete()
        .unwrap();
    let table = b.open_as("b").await.unwrap();
    put(&table, "k", "v3").await;
    table.release_lease().await;
    drop(table);
    let table = a.open_as("a").await.unwrap();
    put(&table, "k", "v4").await;
    drop(table);
    b.lease("a").await.release(bucket.as_ref(), &cipher()).await;
    assert!(b.open_as("b").await.is_err(), "its v3 is older than v4");
}

/// It finds the table taken before publishing anything, so the log of the next one goes on.
#[tokio::test]
async fn a_late_flush_of_the_previous_leaseholder_does_not_land() {
    let dir = tempfile::tempdir().unwrap();
    let bucket = Bucket::new(dir.path());
    let (a, b) = (Host::new(&bucket, dir.path(), "a"), Host::new(&bucket, dir.path(), "b"));
    let first = a.open_as("same").await.unwrap();
    put(&first, "k", "old").await;
    let second = b.open_as("same").await.unwrap();
    put(&second, "k", "new").await;
    assert_replaced(first.flush().await);
    drop(second);

    let second = b.open_as("same").await.unwrap();
    assert_eq!(get(&second, "k").await.as_deref(), Some("new"));
    second.flush().await.unwrap().unwrap();
    assert_eq!(get(&second, "k").await.as_deref(), Some("new"));
}

/// Opens `host` the second time around: under a lease, or without one again.
async fn open_after(host: &Host, leased: bool) -> Table {
    match leased {
        true => host.open_as("later").await.unwrap(),
        false => host.open().await,
    }
}

fn assert_replaced<T>(answer: Result<T>) {
    let error = answer.err().expect("the replaced writer went on");
    assert_eq!(ErrorKind::of(&error), ErrorKind::Conflict, "{error:#}");
}

/// The later one hasn't published, so only its having opened the table shows.
#[tokio::test]
async fn a_writer_without_a_lease_stops_once_another_one_opens_the_table() {
    for leased in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let bucket = Bucket::new(dir.path());
        let (a, b) = (Host::new(&bucket, dir.path(), "a"), Host::new(&bucket, dir.path(), "b"));
        let earlier = a.open().await;
        publish(&earlier, "published", "a").await;
        put(&earlier, "k", "old").await;

        let later = open_after(&b, leased).await;
        put(&later, "k", "new").await;
        let manifest = stored_manifest(&bucket).await;
        assert_replaced(earlier.flush().await);
        assert_eq!(stored_manifest(&bucket).await, manifest, "leased: {leased}");
        assert_replaced(earlier.put(b"k".to_vec(), b"older".to_vec()).await);
        assert_replaced(earlier.delete(b"k".to_vec()).await);
        assert_replaced(earlier.compact().await);
        assert_replaced(earlier.renew_lease().await);

        later.flush().await.unwrap().unwrap();
        assert_eq!(get(&later, "k").await.as_deref(), Some("new"), "leased: {leased}");
        assert_eq!(get(&later, "published").await.as_deref(), Some("a"));
    }
}

#[tokio::test]
async fn a_timer_tells_a_writer_without_a_lease_that_it_was_replaced() {
    let dir = tempfile::tempdir().unwrap();
    let bucket = Bucket::new(dir.path());
    let (a, b) = (Host::new(&bucket, dir.path(), "a"), Host::new(&bucket, dir.path(), "b"));
    let earlier = a.open().await;
    earlier.renew_lease().await.unwrap();
    let _later = b.open_as("later").await.unwrap();
    assert_replaced(earlier.renew_lease().await);
    assert_replaced(earlier.put(b"k".to_vec(), b"v".to_vec()).await);
}

#[tokio::test]
async fn the_log_of_a_replaced_writer_without_a_lease_is_refused() {
    for leased in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let bucket = Bucket::new(dir.path());
        let (a, b) = (Host::new(&bucket, dir.path(), "a"), Host::new(&bucket, dir.path(), "b"));
        put(&a.open().await, "k", "old").await;

        let later = open_after(&b, leased).await;
        put(&later, "k", "new").await;
        later.release_lease().await;
        drop(later);
        assert!(a.refusal().await.contains("a.wal"), "leased: {leased}");

        // Having been refused, it replaced nobody.
        assert_eq!(get(&b.open().await, "k").await.as_deref(), Some("new"));
    }
}

/// Nothing is lost by a refusal, not even what no table would replay.
#[tokio::test]
async fn a_refused_log_keeps_its_incomplete_end() {
    let dir = tempfile::tempdir().unwrap();
    let bucket = Bucket::new(dir.path());
    let (a, b) = (Host::new(&bucket, dir.path(), "a"), Host::new(&bucket, dir.path(), "b"));
    let table = a.open().await;
    put(&table, "first", "v").await;
    let mut log = std::fs::read(&a.wal).unwrap();
    put(&table, "second", "v").await;
    drop(table);
    // As a crash leaves it: with the start it had before that write, which
    // doesn't count it.
    let whole = std::fs::read(&a.wal).unwrap();
    log.extend_from_slice(&whole[log.len()..whole.len() - 3]);
    std::fs::write(&a.wal, &log).unwrap();

    drop(b.open().await);
    let refused = Table::open(a.config(), WriterAccess::SingleProcess, Acknowledge::InLocalLog).await;
    assert_replaced(refused);
    assert_eq!(std::fs::read(&a.wal).unwrap(), log);
}

/// Neither of them opened the table, so they are no reason to stop.
#[tokio::test]
async fn an_open_that_fails_does_not_replace_the_writer() {
    let dir = tempfile::tempdir().unwrap();
    let bucket = Bucket::new(dir.path());
    let (a, b) = (Host::new(&bucket, dir.path(), "a"), Host::new(&bucket, dir.path(), "b"));
    put(&b.open().await, "k", "old").await;
    let table = a.open().await;
    put(&table, "k", "new").await;

    a.refusal().await;
    b.refusal().await;
    table.flush().await.unwrap().unwrap();
    assert_eq!(get(&table, "k").await.as_deref(), Some("new"));
}

/// A crash leaves nothing to wait for, with a lease or without.
#[tokio::test]
async fn a_dead_writer_without_a_lease_blocks_nobody() {
    let dir = tempfile::tempdir().unwrap();
    let bucket = Bucket::new(dir.path());
    let host = Host::new(&bucket, dir.path(), "a");
    put(&host.open().await, "k", "v").await;
    let holder = WriterLease::current(bucket.as_ref(), &cipher(), "t").await.unwrap();
    assert_eq!(holder, None);

    assert_eq!(get(&host.open().await, "k").await.as_deref(), Some("v"));
    let table = host.open_as("a").await.unwrap();
    assert_eq!(get(&table, "k").await.as_deref(), Some("v"));
}

/// What someone does by hand about a lease that looks stuck. Whoever opens the
/// table next finds nothing of the generations there were, unless a flush says.
async fn delete_lease(bucket: &Bucket) {
    bucket
        .delete("t/WRITER-LEASE.json")
        .await
        .unwrap()
        .ensure_complete()
        .unwrap();
    // Generations are told apart by the millisecond.
    tokio::time::sleep(Duration::from_millis(5)).await;
}

#[tokio::test]
async fn a_writer_without_a_lease_replaced_after_its_record_was_deleted_stops() {
    for leased in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let bucket = Bucket::new(dir.path());
        let (a, b) = (Host::new(&bucket, dir.path(), "a"), Host::new(&bucket, dir.path(), "b"));
        let earlier = a.open().await;
        put(&earlier, "k", "old").await;
        delete_lease(&bucket).await;

        let later = open_after(&b, leased).await;
        put(&later, "k", "new").await;
        assert_replaced(earlier.flush().await);
        later.flush().await.unwrap().unwrap();
        assert_eq!(get(&later, "k").await.as_deref(), Some("new"), "leased: {leased}");
    }
}

#[tokio::test]
async fn a_flush_does_not_go_over_that_of_a_holder_that_came_after_the_lease_was_deleted() {
    let dir = tempfile::tempdir().unwrap();
    let bucket = Bucket::new(dir.path());
    let (a, b) = (Host::new(&bucket, dir.path(), "a"), Host::new(&bucket, dir.path(), "b"));
    for _ in 0..2 {
        a.open_as("a").await.unwrap();
    }
    let first = a.open_as("a").await.unwrap();
    put(&first, "k", "old").await;
    delete_lease(&bucket).await;

    let second = b.open_as("b").await.unwrap();
    publish(&second, "k", "new").await;
    assert_replaced(first.flush().await);
    assert_eq!(get(&second, "k").await.as_deref(), Some("new"));
}

#[tokio::test]
async fn a_log_from_before_the_lease_was_deleted_is_refused_after_another_writer() {
    for flushed in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let bucket = Bucket::new(dir.path());
        let (a, b) = (Host::new(&bucket, dir.path(), "a"), Host::new(&bucket, dir.path(), "b"));
        for _ in 0..3 {
            put(&a.open_as("a").await.unwrap(), "k", "old").await;
        }
        delete_lease(&bucket).await;

        let table = b.open_as("b").await.unwrap();
        put(&table, "k", "new").await;
        if flushed {
            table.flush().await.unwrap().unwrap();
        }
        table.release_lease().await;
        drop(table);
        assert!(a.open_as("a").await.is_err(), "flushed: {flushed}");
    }
}

/// The stored manifest of a table that has had `flushes` of them: without
/// encryption anyone who can write to the bucket can store one.
async fn store_flush_count(backend: &dyn Backend, flushes: u64) {
    #[derive(serde::Serialize)]
    struct Manifest {
        sstables: [(); 0],
        generation: Generation,
    }
    #[derive(serde::Serialize)]
    struct Generation {
        flushes: u64,
        flush_id: [u8; 16],
        writer: u64,
    }
    let manifest = Manifest {
        sstables: [],
        generation: Generation {
            flushes,
            flush_id: [1; 16],
            writer: 0,
        },
    };
    let stored = put_json(backend, MANIFEST, &manifest, None, &Cipher::disabled()).await;
    assert_eq!(stored.unwrap(), Cas::Ok);
}

fn clear_config(bucket: &Arc<Bucket>, dir: &Path) -> TableConfig {
    TableConfig::new(bucket.clone(), Cipher::disabled(), "t", dir.join("t.wal"))
}

#[tokio::test]
async fn a_flush_count_with_no_successor_is_refused_as_damaged() {
    let dir = tempfile::tempdir().unwrap();
    let bucket = Bucket::new(dir.path());
    store_flush_count(bucket.as_ref(), u64::MAX).await;

    let writer = Table::open(
        clear_config(&bucket, dir.path()),
        WriterAccess::SingleProcess,
        Acknowledge::InLocalLog,
    )
    .await;
    let error = writer.map(drop).unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");
    let reader = Table::open_read_only(clear_config(&bucket, dir.path())).await;
    let read = match reader {
        Ok(table) => table.get(b"a").await.map(drop),
        Err(error) => Err(error),
    };
    let error = read.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");
}

/// The flush before the last number would store the one that is refused above.
#[tokio::test]
async fn a_flush_does_not_store_a_count_that_would_be_refused() {
    let dir = tempfile::tempdir().unwrap();
    let bucket = Bucket::new(dir.path());
    store_flush_count(bucket.as_ref(), u64::MAX - 1).await;
    let table = Table::open(
        clear_config(&bucket, dir.path()),
        WriterAccess::SingleProcess,
        Acknowledge::InLocalLog,
    )
    .await
    .unwrap();
    put(&table, "a", "1").await;
    let before = stored_manifest(&bucket).await;

    let error = table.flush().await.map(drop).unwrap_err();

    assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");
    assert_eq!(stored_manifest(&bucket).await, before);
    assert_eq!(get(&table, "a").await.as_deref(), Some("1"));
}
