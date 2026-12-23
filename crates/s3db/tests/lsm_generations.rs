//! A log only replays into the table it left: not over rows another log
//! published since, and never less than what it still owes after a crash.

use anyhow::{Result, bail};
use s3db::lsm::Wal;
use s3db::{Backend, Cas, Cipher, DeleteOutcome, LocalBackend, LocalEngine, LocalParams, Table, TableConfig};
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex};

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
            inner: LocalBackend::new(&LocalParams {
                bucket: dir.join("bucket").to_string_lossy().into_owned(),
                engine: LocalEngine::Files,
            }),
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
                self.inner.put_cas(key, body, expected_etag).await?;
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
        Table::open(self.config()).await.unwrap()
    }

    async fn refusal(&self) -> String {
        let refused = Table::open(self.config()).await.err();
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
        let table = host.open().await;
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
            let table = host.open().await;
            assert_eq!(get(&table, "k").await.as_deref(), Some(newest.as_str()), "{faults:?}");
            assert_eq!(get(&table, "first").await.as_deref(), Some("published"), "{faults:?}");
        }
        let table = host.open().await;
        publish(&table, "last", "v").await;
        drop(table);
        assert_eq!(get(&host.open().await, "k").await, Some(newest), "{faults:?}");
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
async fn unmarked_log(path: &Path) {
    let mut wal = Wal::open(path.to_path_buf(), cipher(), "t\0lsm-wal".into())
        .await
        .unwrap();
    wal.append_put(b"k", b"v1").await.unwrap();
}

#[tokio::test]
async fn the_log_of_an_older_version_is_replayed_until_the_table_moves_on() {
    let dir = tempfile::tempdir().unwrap();
    let bucket = Bucket::new(dir.path());
    let (a, b) = (Host::new(&bucket, dir.path(), "a"), Host::new(&bucket, dir.path(), "b"));
    unmarked_log(&a.wal).await;
    unmarked_log(&b.wal).await;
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
    let error = format!("{:#}", table.flush().await.unwrap_err());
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
    assert!(host.refusal().await.contains("older manifest"));
    // For whoever restored that manifest on purpose.
    std::fs::remove_file(&host.wal).unwrap();
    assert_eq!(get(&host.open().await, "a").await.as_deref(), Some("1"));
}
