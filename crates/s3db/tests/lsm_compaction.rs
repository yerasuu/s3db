//! What a compaction leaves in the bucket, and what it reports.

use anyhow::{Result, bail};
use s3db::lsm::tick;
use s3db::{
    Backend, Cas, Cipher, DeleteOutcome, LocalBackend, LocalEngine, LocalParams, LsmMaintenanceConfig, Table,
    TableConfig,
};
use std::path::Path;
use std::sync::Arc;

fn cipher() -> Cipher {
    Cipher::derive("lsm compaction passphrase", &[6u8; 16]).unwrap()
}

#[allow(deprecated)]
fn bucket(dir: &Path) -> Arc<dyn Backend> {
    Arc::new(LocalBackend::new(&LocalParams {
        bucket: dir.join("bucket").to_string_lossy().into_owned(),
        engine: LocalEngine::Files,
    }))
}

async fn open(backend: Arc<dyn Backend>, dir: &Path) -> Table {
    Table::open(TableConfig::new(backend, cipher(), "t", dir.join("t.wal")))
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
