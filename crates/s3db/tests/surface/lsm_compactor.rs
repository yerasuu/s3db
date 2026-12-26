use crate::common;
use s3db::backend::Backend;
use s3db::cipher::Cipher;
use s3db::lsm::compactor::*;
use s3db::lsm::{Acknowledge, Table, TableConfig, WriterAccess};
use std::sync::Arc;

fn test_backend(root: &std::path::Path) -> Arc<dyn Backend> {
    Arc::new(common::files_backend(root))
}

fn test_cipher() -> Cipher {
    Cipher::derive("test passphrase", &[7u8; s3db::cipher::SALT_LEN]).unwrap()
}

#[tokio::test]
async fn compact_of_zero_or_one_sstable_is_a_no_op() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = (test_backend(dir.path()), test_cipher());

    let report = compact(backend.as_ref(), &cipher, "t", None, 500).await.unwrap();
    assert_eq!(report, CompactionReport::default());

    let table = Table::open(
        TableConfig::new(backend.clone(), cipher.clone(), "t", dir.path().join("t.wal")),
        WriterAccess::SingleProcess,
        Acknowledge::InLocalLog,
    )
    .await
    .unwrap();
    table.put(b"a".to_vec(), b"1".to_vec()).await.unwrap();
    table.flush().await.unwrap();

    let report = compact(backend.as_ref(), &cipher, "t", None, 500).await.unwrap();
    assert_eq!(report.sstables_before, 1);
    assert_eq!(report.sstables_after, 1);
}

#[tokio::test]
async fn compact_merges_several_sstables_into_one_keeping_the_newest_value() {
    let dir = tempfile::tempdir().unwrap();
    let (backend, cipher) = (test_backend(dir.path()), test_cipher());
    let table = Table::open(
        TableConfig::new(backend.clone(), cipher.clone(), "t", dir.path().join("t.wal")),
        WriterAccess::SingleProcess,
        Acknowledge::InLocalLog,
    )
    .await
    .unwrap();

    table.put(b"a".to_vec(), b"old".to_vec()).await.unwrap();
    table.put(b"b".to_vec(), b"1".to_vec()).await.unwrap();
    table.flush().await.unwrap();
    table.put(b"a".to_vec(), b"new".to_vec()).await.unwrap(); // overwrite across sstables
    table.put(b"c".to_vec(), b"1".to_vec()).await.unwrap();
    table.flush().await.unwrap();

    let report = compact(backend.as_ref(), &cipher, "t", None, 500).await.unwrap();
    assert_eq!(report.sstables_before, 2);
    assert_eq!(report.sstables_after, 1);
    assert_eq!(report.rows_read, 4);
    assert_eq!(report.rows_after, 3);

    // The table still answers correctly through the normal read path.
    assert_eq!(table.get(b"a").await.unwrap(), Some(b"new".to_vec()));
    assert_eq!(table.get(b"b").await.unwrap(), Some(b"1".to_vec()));
    assert_eq!(table.get(b"c").await.unwrap(), Some(b"1".to_vec()));
}

#[tokio::test]
async fn table_compact_and_should_compact_delegate_correctly() {
    let dir = tempfile::tempdir().unwrap();
    let backend = test_backend(dir.path());
    let cipher = test_cipher();
    let table = Table::open(
        TableConfig::new(backend, cipher, "t", dir.path().join("t.wal")),
        WriterAccess::SingleProcess,
        Acknowledge::InLocalLog,
    )
    .await
    .unwrap();
    assert!(!table.should_compact().await.unwrap());

    for i in 0..2u32 {
        table.put(format!("k{i}").into_bytes(), b"v".to_vec()).await.unwrap();
        table.flush().await.unwrap();
    }
    let report = table.compact().await.unwrap();
    assert_eq!(report.sstables_before, 2);
    assert_eq!(report.sstables_after, 1);
}
