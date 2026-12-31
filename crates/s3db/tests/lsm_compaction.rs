//! What a compaction leaves in the bucket, and what it reports.

use anyhow::{Result, bail};
use s3db::ErrorKind;
use s3db::lsm::tick;
use s3db::{
    Acknowledge, Backend, CacheConfig, CachedBackend, Cas, Cipher, DeleteOutcome, LocalBackend, LocalEngine,
    LocalParams, LsmMaintenanceConfig, Table, TableConfig, WriterAccess,
};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

fn cipher() -> Cipher {
    Cipher::derive("lsm compaction passphrase", &[6u8; 16]).unwrap()
}

#[allow(deprecated)]
fn bucket(dir: &Path) -> Arc<dyn Backend> {
    Arc::new(LocalBackend::new(&LocalParams::new(
        dir.join("bucket").to_string_lossy().into_owned(),
        LocalEngine::Files,
    )))
}

async fn open(backend: Arc<dyn Backend>, dir: &Path) -> Table {
    Table::open(
        TableConfig::new(backend, cipher(), "t", dir.join("t.wal")),
        WriterAccess::SingleProcess,
        Acknowledge::InLocalLog,
    )
    .await
    .unwrap()
}

/// One SSTable per key.
async fn flush_each(table: &Table, keys: &[&str]) {
    for key in keys {
        table.put(key.as_bytes().to_vec(), b"v".to_vec()).await.unwrap();
        table.flush().await.unwrap().unwrap();
    }
}

async fn stored(backend: &dyn Backend) -> Vec<String> {
    let listed = backend.list_prefix("t/sst/").await.unwrap();
    listed.into_iter().map(|(key, _)| key).collect()
}

/// Lets everything through except deletes.
#[derive(Debug)]
struct RefusesDeletes(Arc<dyn Backend>);

#[async_trait::async_trait]
impl Backend for RefusesDeletes {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.0.get(key).await
    }

    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        self.0.put_cas(key, body, expected_etag).await
    }

    async fn delete(&self, _key: &str) -> Result<DeleteOutcome> {
        bail!("deletes are refused")
    }

    async fn delete_cas(&self, _key: &str, _etag: &str) -> Result<Cas> {
        bail!("deletes are refused")
    }

    async fn delete_many(&self, _keys: &[String]) -> Result<DeleteOutcome> {
        bail!("deletes are refused")
    }

    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        self.0.list_prefix(prefix).await
    }

    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.0.get_range(key, offset, len).await
    }

    #[cfg(feature = "streaming")]
    async fn put_stream(&self, key: &str, source: &Path) -> Result<()> {
        self.0.put_stream(key, source).await
    }

    #[cfg(feature = "streaming")]
    async fn get_stream(&self, key: &str, dest: &Path) -> Result<()> {
        self.0.get_stream(key, dest).await
    }
}

#[tokio::test]
async fn a_compaction_that_cannot_delete_what_it_replaced_still_happened() {
    let dir = tempfile::tempdir().unwrap();
    let backend = Arc::new(RefusesDeletes(bucket(dir.path())));
    let table = open(backend.clone(), dir.path()).await;
    flush_each(&table, &["a", "b"]).await;

    let report = table.compact().await.unwrap();
    assert_eq!((report.sstables_before, report.sstables_after), (2, 1));
    assert_eq!(report.rows_after, 2);
    assert_eq!(stored(backend.as_ref()).await.len(), 3);

    flush_each(&table, &["c", "d", "e"]).await;
    let report = tick(&table, &LsmMaintenanceConfig::default()).await.unwrap();
    assert_eq!(report.compaction.unwrap().sstables_before, 4);
    assert_eq!(table.scan(None, None).await.unwrap().len(), 5);
}

fn now_ms() -> u128 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis()
}

#[tokio::test]
async fn a_compaction_deletes_old_sstables_nothing_lists_and_only_those() {
    let dir = tempfile::tempdir().unwrap();
    let backend = bucket(dir.path());
    let table = open(backend.clone(), dir.path()).await;
    let hour = 60 * 60 * 1000;
    let orphans = [
        "t/sst/1700000000000-00112233aabbccdd.sst".to_string(),
        format!("t/sst/{}-00112233aabbccdd.sst", now_ms() - 2 * hour),
    ];
    let not_ours_to_delete = [
        // Could still be on its way to the manifest.
        format!("t/sst/{}-00112233aabbccdd.sst", now_ms() - hour / 2),
        // From a machine whose clock runs ahead.
        format!("t/sst/{}-00112233aabbccdd.sst", now_ms() + 2 * hour),
        "t/sst/1700000000000-notes.sst".to_string(),
        "t/sst/1700000000000-00112233aabbccdd.sst.bak".to_string(),
        "t/sst/old/1700000000000-00112233aabbccdd.sst".to_string(),
        "t2/sst/1700000000000-00112233aabbccdd.sst".to_string(),
    ];
    for key in orphans.iter().chain(&not_ours_to_delete) {
        assert_eq!(backend.put_cas(key, b"x".to_vec(), None).await.unwrap(), Cas::Ok);
    }

    flush_each(&table, &["a", "b"]).await;
    table.compact().await.unwrap();
    assert_eq!(table.scan(None, None).await.unwrap().len(), 2);
    for key in &orphans {
        assert!(backend.get(key).await.unwrap().1.is_none(), "{key} is still there");
    }
    for key in &not_ours_to_delete {
        assert!(backend.get(key).await.unwrap().1.is_some(), "{key} was deleted");
    }
    assert_eq!(stored(backend.as_ref()).await.len(), 1 + 5);
}

/// Compacts the table right before the next write to its manifest.
#[derive(Debug)]
struct CompactsInBetween {
    inner: Arc<dyn Backend>,
    armed: AtomicBool,
    last_upload_before_compacting: Mutex<Option<String>>,
}

#[async_trait::async_trait]
impl Backend for CompactsInBetween {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.inner.get(key).await
    }

    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        if key.ends_with("MANIFEST.json") && self.armed.swap(false, Ordering::SeqCst) {
            s3db::compact(self.inner.as_ref(), &cipher(), "t", None, 500).await?;
        }
        if self.armed.load(Ordering::SeqCst) {
            *self.last_upload_before_compacting.lock().unwrap() = Some(key.to_string());
        }
        self.inner.put_cas(key, body, expected_etag).await
    }

    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        self.inner.delete(key).await
    }

    async fn delete_cas(&self, key: &str, etag: &str) -> Result<Cas> {
        self.inner.delete_cas(key, etag).await
    }

    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        self.inner.delete_many(keys).await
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

/// The compaction may have found the object the flush had uploaded and, with
/// no manifest listing it, deleted it as an orphan.
#[tokio::test]
async fn a_flush_overtaken_by_a_compaction_does_not_list_what_it_uploaded_before() {
    let dir = tempfile::tempdir().unwrap();
    let backend = Arc::new(CompactsInBetween {
        inner: bucket(dir.path()),
        armed: AtomicBool::new(false),
        last_upload_before_compacting: Mutex::new(None),
    });
    let table = open(backend.clone(), dir.path()).await;
    flush_each(&table, &["a", "b"]).await;

    table.put(b"c".to_vec(), b"v".to_vec()).await.unwrap();
    backend.armed.store(true, Ordering::SeqCst);
    let flushed = table.flush().await.unwrap().unwrap();
    let uploaded = backend.last_upload_before_compacting.lock().unwrap().clone();
    assert_ne!(Some(&flushed.key), uploaded.as_ref());
    // Harmless if the compaction does delete it, so do it for sure.
    backend
        .delete(&uploaded.unwrap())
        .await
        .unwrap()
        .ensure_complete()
        .unwrap();
    for key in ["a", "b", "c"] {
        assert_eq!(table.get(key.as_bytes()).await.unwrap(), Some(b"v".to_vec()));
    }
}

/// Another process compacts, so nothing tells this one's cache that the
/// manifest in it names SSTables that are gone.
#[tokio::test]
async fn a_table_behind_a_cache_survives_a_compaction_made_elsewhere() {
    let dir = tempfile::tempdir().unwrap();
    let writer = open(bucket(dir.path()), dir.path()).await;
    flush_each(&writer, &["a", "b"]).await;

    let cached = || -> Arc<dyn Backend> {
        // Far longer than the test: only an eviction can refresh the manifest.
        let config = {
            let mut built = CacheConfig::default();
            built.ttl = Duration::from_secs(3600);
            built
        };
        Arc::new(CachedBackend::new(bucket(dir.path()), config))
    };
    let reader = |name: &str| TableConfig::new(cached(), cipher(), "t", dir.path().join(name));
    let gets = Table::open_read_only(reader("gets.wal")).await.unwrap();
    let scans = Table::open_read_only(reader("scans.wal")).await.unwrap();
    let compacts = Table::open(
        reader("compacts.wal"),
        WriterAccess::SingleProcess,
        Acknowledge::InLocalLog,
    )
    .await
    .unwrap();
    for table in [&gets, &scans, &compacts] {
        assert_eq!(table.scan(None, None).await.unwrap().len(), 2);
    }

    let elsewhere = bucket(dir.path());
    s3db::compact(elsewhere.as_ref(), &cipher(), "t", None, 500)
        .await
        .unwrap();
    assert_eq!(gets.get(b"a").await.unwrap(), Some(b"v".to_vec()));
    assert_eq!(scans.scan(None, None).await.unwrap().len(), 2);
    assert_eq!(compacts.compact().await.unwrap().sstables_before, 1);
}

/// `object` without its blocks from `keep` on, which takes no key to do.
fn without_blocks_from(object: &[u8], keep: usize) -> Vec<u8> {
    let (body, footer_len) = object.split_last_chunk::<8>().unwrap();
    let footer = &body[body.len() - u64::from_le_bytes(*footer_len) as usize..];
    let mut end = 0;
    for _ in 0..keep {
        end += 4 + u32::from_le_bytes(object[end..end + 4].try_into().unwrap()) as usize;
    }
    [&object[..end], footer, footer_len].concat()
}

/// The merge would lose the rows of the missing blocks, bring back what their
/// tombstones deleted, and then delete the objects that can still prove it.
#[tokio::test]
async fn an_sstable_with_blocks_cut_out_stops_the_compaction() {
    for keep in [0, 1, 2] {
        let dir = tempfile::tempdir().unwrap();
        let backend = bucket(dir.path());
        let config = TableConfig::new(backend.clone(), cipher(), "t", dir.path().join("t.wal")).with_rows_per_block(1);
        let table = Table::open(config, WriterAccess::SingleProcess, Acknowledge::InLocalLog)
            .await
            .unwrap();
        for key in ["a", "b"] {
            table.put(key.into(), b"old".to_vec()).await.unwrap();
        }
        table.flush().await.unwrap().unwrap();
        table.put(b"a".to_vec(), b"new".to_vec()).await.unwrap();
        table.delete(b"b".to_vec()).await.unwrap();
        table.put(b"c".to_vec(), b"new".to_vec()).await.unwrap();
        let newer = table.flush().await.unwrap().unwrap().key;

        let (whole, etag) = backend.get(&newer).await.unwrap();
        let cut = without_blocks_from(&whole, keep);
        assert_eq!(backend.put_cas(&newer, cut, etag.as_deref()).await.unwrap(), Cas::Ok);
        let before = stored(backend.as_ref()).await;
        let error = table.compact().await.expect_err("merged what was left of it");
        assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{:#}", error);
        assert!(format!("{error:#}").contains(&newer), "{error:#}");
        assert_eq!(stored(backend.as_ref()).await, before, "{keep} blocks left");

        // Nothing was given up: the original object back in place is enough.
        let (_, etag) = backend.get(&newer).await.unwrap();
        assert_eq!(backend.put_cas(&newer, whole, etag.as_deref()).await.unwrap(), Cas::Ok);
        assert_eq!(table.compact().await.unwrap().rows_read, 5);
        let rows = table.scan(None, None).await.unwrap();
        assert_eq!(
            rows,
            [(b"a".to_vec(), b"new".to_vec()), (b"c".to_vec(), b"new".to_vec())]
        );
    }
}
