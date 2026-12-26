use super::*;
use crate::lsm::{Acknowledge, Table, TableConfig, WriterAccess};
use std::sync::Arc;

fn test_backend(root: &std::path::Path) -> Arc<dyn Backend> {
    Arc::new(crate::local::test_support::files_backend(root))
}

fn test_cipher() -> Cipher {
    Cipher::derive("test passphrase", &[7u8; crate::cipher::SALT_LEN]).unwrap()
}

#[test]
fn should_compact_respects_the_threshold() {
    assert!(!should_compact(0));
    assert!(!should_compact(DEFAULT_COMPACTION_THRESHOLD - 1));
    assert!(should_compact(DEFAULT_COMPACTION_THRESHOLD));
    assert!(should_compact(DEFAULT_COMPACTION_THRESHOLD + 10));
}

#[tokio::test]
async fn compact_drops_tombstones_for_keys_fully_covered_by_the_merge() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = (test_backend(dir.path()), test_cipher());
    let table = Table::open(
        TableConfig::new(backend.clone(), cipher.clone(), "t", dir.path().join("t.wal")),
        WriterAccess::SingleProcess,
        Acknowledge::InLocalLog,
    )
    .await
    .unwrap();

    table.put(b"a".to_vec(), b"1".to_vec()).await.unwrap();
    table.flush().await.unwrap();
    table.delete(b"a".to_vec()).await.unwrap();
    table.flush().await.unwrap();

    let report = compact(backend.as_ref(), &cipher, "t", None, 500).await.unwrap();
    assert_eq!(report.rows_after, 0, "the tombstoned key must not survive the merge");
    assert_eq!(
        report.sstables_after, 0,
        "a fully tombstoned table compacts down to zero SSTables"
    );
    assert_eq!(table.get(b"a").await.unwrap(), None);

    // The manifest itself reflects zero SSTables, not just an empty read.
    let (manifest, _) = manifest::load(backend.as_ref(), &cipher, "t").await.unwrap();
    assert!(manifest.sstables.is_empty());
}

#[tokio::test]
async fn compact_deletes_the_old_sstable_objects() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = (test_backend(dir.path()), test_cipher());
    let table = Table::open(
        TableConfig::new(backend.clone(), cipher.clone(), "t", dir.path().join("t.wal")),
        WriterAccess::SingleProcess,
        Acknowledge::InLocalLog,
    )
    .await
    .unwrap();
    table.put(b"a".to_vec(), b"1".to_vec()).await.unwrap();
    table.flush().await.unwrap();
    table.put(b"b".to_vec(), b"2".to_vec()).await.unwrap();
    table.flush().await.unwrap();

    let (before, _) = manifest::load(backend.as_ref(), &cipher, "t").await.unwrap();
    let old_keys: Vec<String> = before.sstables.iter().map(|e| e.key.clone()).collect();

    compact(backend.as_ref(), &cipher, "t", None, 500).await.unwrap();

    for key in old_keys {
        let (_, etag) = backend.get(&key).await.unwrap();
        assert!(etag.is_none(), "{key} should have been deleted after compaction");
    }
}
