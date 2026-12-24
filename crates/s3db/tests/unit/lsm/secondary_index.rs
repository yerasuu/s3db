use super::*;
use crate::backend::Backend;
use crate::cipher::Cipher;
use std::sync::Arc;

fn test_backend(root: &std::path::Path) -> Arc<dyn Backend> {
    Arc::new(crate::local::test_support::files_backend(root))
}

fn test_cipher() -> Cipher {
    Cipher::derive("test passphrase", &[7u8; crate::cipher::SALT_LEN]).unwrap()
}

#[test]
fn compose_key_then_split_key_round_trips() {
    let composite = compose_key(b"active", b"row-1");
    assert_eq!(
        split_key(&composite).unwrap(),
        (b"active".as_slice(), b"row-1".as_slice())
    );
}

#[test]
fn split_key_rejects_a_key_with_no_separator() {
    assert!(split_key(b"no-separator-here").is_err());
}

#[test]
fn prefix_successor_increments_the_last_byte() {
    assert_eq!(prefix_successor(b"ab\x00"), Some(b"ab\x01".to_vec()));
}

#[test]
fn prefix_successor_drops_trailing_ff_bytes_before_incrementing() {
    assert_eq!(prefix_successor(&[0x61, 0xFF]), Some(vec![0x62]));
}

#[test]
fn prefix_successor_of_all_ff_bytes_is_none() {
    assert_eq!(prefix_successor(&[0xFF, 0xFF]), None);
}

/// A lookup/delete pair must survive a real flush, not just live in the
/// memtable -- exercises the underlying `Table::scan`'s SSTable path.
#[tokio::test]
async fn lookup_finds_entries_after_a_flush() {
    let dir = tempfile::tempdir().unwrap();
    let backend = test_backend(dir.path());
    let config = TableConfig::new(backend, test_cipher(), "by_status", dir.path().join("index.wal"));
    let index = SecondaryLsmIndex::open(config, WriterAccess::SingleProcess)
        .await
        .unwrap();
    index.put(b"active", b"row-1").await.unwrap();
    index.put(b"archived", b"row-2").await.unwrap();
    index.table.flush().await.unwrap();

    assert_eq!(index.lookup(b"active").await.unwrap(), vec![b"row-1".to_vec()]);
    assert_eq!(index.lookup(b"archived").await.unwrap(), vec![b"row-2".to_vec()]);
}
