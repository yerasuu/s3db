//! What goes wrong in an LSM table, told apart by `ErrorKind`.

use s3db::{
    Acknowledge, Backend, Cas, Cipher, CipherAlgorithm, ColumnDef, CompressionStrategy, ErrorKind, LocalBackend,
    LocalEngine, LocalParams, Schema, Table, TableConfig, Value, ValueKind, WriterAccess,
};
use std::path::Path;
use std::sync::Arc;

#[allow(deprecated)]
fn bucket(dir: &Path) -> Arc<dyn Backend> {
    Arc::new(LocalBackend::new(&LocalParams::new(
        dir.join("bucket").to_string_lossy().into_owned(),
        LocalEngine::Files,
    )))
}

fn config(backend: &Arc<dyn Backend>, dir: &Path, key: u8) -> TableConfig {
    let cipher = Cipher::from_key(&[key; 32], CipherAlgorithm::default());
    TableConfig::new(backend.clone(), cipher, "t", dir.join("t.wal"))
}

async fn open(config: TableConfig) -> Table {
    Table::open(config, WriterAccess::SingleProcess, Acknowledge::InLocalLog)
        .await
        .unwrap()
}

fn numbers() -> Schema {
    Schema::new(vec![ColumnDef::new("n", ValueKind::Int64)])
}

#[track_caller]
fn assert_kind(error: &anyhow::Error, kind: ErrorKind) {
    assert_eq!(ErrorKind::of(error), kind, "{error:#}");
}

/// Overwrites the one SSTable, leaving its size, with `change` applied.
async fn damage_sstable(backend: &Arc<dyn Backend>, change: impl Fn(&mut [u8])) {
    let listed = backend.list_prefix("t/").await.unwrap();
    let (key, _) = listed.iter().find(|(key, _)| key.ends_with(".sst")).unwrap();
    let (mut body, etag) = backend.get(key).await.unwrap();
    change(&mut body);
    let written = backend.put_cas(key, body, etag.as_deref()).await;
    assert_eq!(written.unwrap(), Cas::Ok);
}

#[tokio::test]
async fn a_damaged_sstable_is_corrupt() {
    // The first block, then the footer.
    for at_the_end in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let backend = bucket(dir.path());
        let table = open(config(&backend, dir.path(), 7)).await;
        table.put(b"a".to_vec(), b"1".to_vec()).await.unwrap();
        table.flush().await.unwrap().unwrap();
        damage_sstable(&backend, |body| {
            let at = if at_the_end { body.len() - 10 } else { 20 };
            body[at] ^= 1;
        })
        .await;
        let error = table.get(b"a").await.unwrap_err();
        assert_kind(&error, ErrorKind::Corrupt);
    }
}

#[tokio::test]
async fn a_log_under_another_key_is_corrupt() {
    let dir = tempfile::tempdir().unwrap();
    let backend = bucket(dir.path());
    let table = open(config(&backend, dir.path(), 7)).await;
    table.put(b"a".to_vec(), b"1".to_vec()).await.unwrap();
    table.put(b"b".to_vec(), b"2".to_vec()).await.unwrap();
    drop(table);
    let Err(error) = Table::open(
        config(&backend, dir.path(), 8),
        WriterAccess::SingleProcess,
        Acknowledge::InLocalLog,
    )
    .await
    else {
        panic!("replayed with another key");
    };
    assert_kind(&error, ErrorKind::Corrupt);
}

#[tokio::test]
async fn typed_calls_tell_the_callers_bytes_from_the_stored_ones() {
    let dir = tempfile::tempdir().unwrap();
    let backend = bucket(dir.path());
    let table = open(config(&backend, dir.path(), 7)).await;
    let error = table.put_typed(b"a".to_vec(), vec![Value::Int64(1)]).await.unwrap_err();
    assert_kind(&error, ErrorKind::InvalidInput);
    for error in [
        table.get_typed(b"a").await.map(drop).unwrap_err(),
        table.scan_typed(None, None).await.map(drop).unwrap_err(),
        table.scan_typed_where(None, None, &[]).await.map(drop).unwrap_err(),
    ] {
        assert_kind(&error, ErrorKind::InvalidInput);
    }
    table.put(b"a".to_vec(), b"not a row".to_vec()).await.unwrap();
    drop(table);

    let table = open(config(&backend, dir.path(), 7).with_schema(numbers())).await;
    let error = table.put(b"b".to_vec(), b"not a row".to_vec()).await.unwrap_err();
    assert_kind(&error, ErrorKind::InvalidInput);
    let error = table.get_typed(b"a").await.unwrap_err();
    assert_kind(&error, ErrorKind::Corrupt);
}

/// A row the log or a table holds that the schema can't take: `flush` and the
/// reads were passed nothing wrong, the stored data is what doesn't fit.
#[tokio::test]
async fn a_stored_row_that_doesnt_match_the_schema_is_corrupt() {
    let dir = tempfile::tempdir().unwrap();
    let backend = bucket(dir.path());
    let text = Schema::new(vec![ColumnDef::new("n", ValueKind::Text)]);
    let table = open(config(&backend, dir.path(), 7).with_schema(text)).await;
    let row = vec![Value::Text("one".to_string())];
    table.put_typed(b"a".to_vec(), row).await.unwrap();
    drop(table);

    let table = open(config(&backend, dir.path(), 7).with_schema(numbers())).await;
    for error in [
        table.get_typed(b"a").await.map(drop).unwrap_err(),
        table.scan_typed(None, None).await.map(drop).unwrap_err(),
        table.flush().await.map(drop).unwrap_err(),
    ] {
        assert_kind(&error, ErrorKind::Corrupt);
    }
}

#[tokio::test]
async fn flushing_logged_bytes_that_are_no_row_is_corrupt() {
    let dir = tempfile::tempdir().unwrap();
    let backend = bucket(dir.path());
    let table = open(config(&backend, dir.path(), 7)).await;
    table.put(b"a".to_vec(), b"not a row".to_vec()).await.unwrap();
    drop(table);
    let table = open(config(&backend, dir.path(), 7).with_schema(numbers())).await;
    let error = table.flush().await.map(drop).unwrap_err();
    assert_kind(&error, ErrorKind::Corrupt);
}

/// A flushed table with one row, its backend and its directory.
async fn flushed(key: u8) -> (tempfile::TempDir, Arc<dyn Backend>, Table) {
    let dir = tempfile::tempdir().unwrap();
    let backend = bucket(dir.path());
    let table = open(config(&backend, dir.path(), key)).await;
    table.put(b"a".to_vec(), b"1".to_vec()).await.unwrap();
    table.flush().await.unwrap().unwrap();
    (dir, backend, table)
}

/// Lengths too long for what follows them. Added to an offset, these overflow a
/// 32-bit `usize`; on 64 bits they are only out of bounds.
#[tokio::test]
async fn a_forged_bloom_length_is_corrupt() {
    let (_dir, backend, table) = flushed(7).await;
    let cipher = Cipher::from_key(&[7; 32], CipherAlgorithm::default());
    let listed = backend.list_prefix("t/sst/").await.unwrap();
    let sstable = listed[0].0.clone();
    let aad = format!("{sstable}#footer");
    let overhead = cipher.seal(&aad, &[], CompressionStrategy::None).unwrap().len();
    damage_sstable(&backend, |body| {
        let end = body.len() - 8;
        let footer_len = u64::from_le_bytes(body[end..].try_into().unwrap()) as usize;
        // Sealed with the table's own key, and as long as the real one, so that
        // only what the footer says is wrong.
        let mut plain = vec![0; footer_len - overhead];
        plain[..4].copy_from_slice(&u32::MAX.to_le_bytes());
        let forged = cipher.seal(&aad, &plain, CompressionStrategy::None).unwrap();
        body[end - footer_len..end].copy_from_slice(&forged);
    })
    .await;
    let error = table.get(b"a").await.unwrap_err();
    assert_kind(&error, ErrorKind::Corrupt);
    assert!(format!("{error:#}").contains("declared bloom filter"), "{error:#}");
}

#[tokio::test]
async fn a_forged_block_or_footer_length_stops_a_compaction() {
    // The first block's length prefix; then a footer length whose low half is the true one.
    for in_footer in [false, true] {
        let (_dir, backend, table) = flushed(7).await;
        table.put(b"b".to_vec(), b"2".to_vec()).await.unwrap();
        table.flush().await.unwrap().unwrap();
        damage_sstable(&backend, |body| {
            if in_footer {
                let high_half = body.len() - 4;
                body[high_half] = 1;
            } else {
                body[..4].copy_from_slice(&u32::MAX.to_le_bytes());
            }
        })
        .await;
        let error = table.compact().await.unwrap_err();
        assert_kind(&error, ErrorKind::Corrupt);
    }
}
