//! A `SecondaryLsmIndex` reaches the bucket, and the processes that read it.

use s3db::lsm::{WriterAccess, WriterLease, tick};
use s3db::{
    Backend, Cipher, LocalBackend, LocalEngine, LocalParams, LsmMaintenanceConfig, SecondaryLsmIndex, TableConfig,
};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

fn cipher() -> Cipher {
    Cipher::derive("lsm index passphrase", &[3u8; 16]).unwrap()
}

#[allow(deprecated)]
fn bucket(dir: &Path) -> Arc<dyn Backend> {
    Arc::new(LocalBackend::new(&LocalParams::new(
        dir.join("bucket").to_string_lossy().into_owned(),
        LocalEngine::Files,
    )))
}

fn config(dir: &Path, wal: &str) -> TableConfig {
    TableConfig::new(bucket(dir), cipher(), "rows/by_status", dir.join(wal))
}

#[tokio::test]
async fn an_index_is_published_and_read_from_another_handle() {
    let dir = tempfile::tempdir().unwrap();
    let writer = SecondaryLsmIndex::open(config(dir.path(), "writer.wal"), WriterAccess::SingleProcess)
        .await
        .unwrap();
    let reader = SecondaryLsmIndex::open_read_only(config(dir.path(), "reader.wal"))
        .await
        .unwrap();
    let publish = {
        let mut built = LsmMaintenanceConfig::default();
        built.flush_even_if_small = true;
        built
    };

    writer.put(b"open", b"row0").await.unwrap();
    assert!(reader.lookup(b"open").await.unwrap().is_empty());
    let report = tick(writer.table(), &publish).await.unwrap();
    assert_eq!(report.flushed.unwrap().row_count, 1);
    assert_eq!(reader.lookup(b"open").await.unwrap(), [b"row0".to_vec()]);

    writer.delete(b"open", b"row0").await.unwrap();
    writer.put(b"closed", b"row0").await.unwrap();
    writer.table().flush().await.unwrap().unwrap();
    let report = writer.table().compact().await.unwrap();
    assert_eq!((report.sstables_before, report.sstables_after), (2, 1));
    assert_eq!(
        reader.scan(None, None).await.unwrap(),
        [(b"closed".to_vec(), b"row0".to_vec())]
    );

    // What was flushed is in the bucket, so the next start has nothing to
    // replay.
    drop(writer);
    let writer = SecondaryLsmIndex::open(config(dir.path(), "writer.wal"), WriterAccess::SingleProcess)
        .await
        .unwrap();
    assert!(writer.table().is_empty().await);
    assert_eq!(writer.lookup(b"closed").await.unwrap(), [b"row0".to_vec()]);
}

#[tokio::test]
async fn a_read_only_index_refuses_writes_and_creates_no_log() {
    let dir = tempfile::tempdir().unwrap();
    let reader = SecondaryLsmIndex::open_read_only(config(dir.path(), "reader.wal"))
        .await
        .unwrap();
    assert!(reader.put(b"open", b"row0").await.is_err());
    assert!(reader.delete(b"open", b"row0").await.is_err());
    assert!(!dir.path().join("reader.wal").exists());
}

#[tokio::test]
async fn an_index_can_renew_and_release_its_writer_lease() {
    let dir = tempfile::tempdir().unwrap();
    let ttl = Duration::from_secs(60);
    let lease = WriterLease::acquire(bucket(dir.path()).as_ref(), &cipher(), "rows/by_status", "me", ttl)
        .await
        .unwrap();
    let index = SecondaryLsmIndex::open(config(dir.path(), "writer.wal"), WriterAccess::Leased(lease))
        .await
        .unwrap();
    index.table().renew_lease().await.unwrap();
    index.put(b"open", b"row0").await.unwrap();
    assert_eq!(index.table().lease_holder().await.unwrap().as_deref(), Some("me"));

    index.table().release_lease().await;
    assert_eq!(index.table().lease_holder().await.unwrap(), None);
    assert!(index.put(b"open", b"row1").await.is_err());
}
