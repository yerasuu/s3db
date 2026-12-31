use super::*;
use crate::Cas;
use crate::backend::DeleteOutcome;
use crate::lsm::value::{ColumnDef, ValueKind};
use std::time::Duration;

fn test_backend(root: &std::path::Path) -> Arc<dyn Backend> {
    Arc::new(crate::local::test_support::files_backend(root))
}

fn test_cipher() -> Cipher {
    Cipher::derive("test passphrase", &[13u8; crate::cipher::SALT_LEN]).unwrap()
}

async fn open_table(dir: &std::path::Path) -> Table {
    let backend = test_backend(dir);
    let config = TableConfig::new(backend, test_cipher(), "audit_log", dir.join("table.wal"));
    Table::open(config, WriterAccess::SingleProcess, Acknowledge::InLocalLog)
        .await
        .unwrap()
}

/// Parks every `put_cas` until the test opens the gate, so "while the flush is
/// uploading" is an ordering the test controls rather than a guess at timing.
#[derive(Debug)]
struct PutGate {
    entered: tokio::sync::Semaphore,
    open: tokio::sync::Semaphore,
}

impl PutGate {
    fn closed() -> Arc<Self> {
        Arc::new(PutGate {
            entered: tokio::sync::Semaphore::new(0),
            open: tokio::sync::Semaphore::new(0),
        })
    }
}

/// Wraps a real backend so `put_cas` can be held at a gate and/or made to fail
/// on demand -- lets a test observe what happens *during* `Table::flush`'s
/// network I/O (a concurrent `put`'s own latency, what a failure restores)
/// instead of only ever seeing the before/after.
#[derive(Debug)]
struct FaultyPutCas {
    inner: Arc<dyn Backend>,
    fail: bool,
    gate: Option<Arc<PutGate>>,
}

#[async_trait::async_trait]
impl Backend for FaultyPutCas {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.inner.get(key).await
    }
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        // Opening the table writes too, to its lease and its manifest.
        if !key.ends_with(".sst") {
            return self.inner.put_cas(key, body, expected_etag).await;
        }
        if let Some(gate) = &self.gate {
            gate.entered.add_permits(1);
            // Dropped at once: one permit opens the gate for good.
            drop(gate.open.acquire().await?);
        }
        if self.fail {
            anyhow::bail!("simulated put_cas failure");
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
    async fn put_stream(&self, key: &str, source: &std::path::Path) -> Result<()> {
        self.inner.put_stream(key, source).await
    }
    #[cfg(feature = "streaming")]
    async fn get_stream(&self, key: &str, dest: &std::path::Path) -> Result<()> {
        self.inner.get_stream(key, dest).await
    }
}

#[tokio::test]
async fn flush_records_the_sstable_in_the_manifest() {
    let dir = tempfile::tempdir().unwrap();
    let backend = test_backend(dir.path());
    let cipher = test_cipher();
    let config = TableConfig::new(
        backend.clone(),
        cipher.clone(),
        "audit_log",
        dir.path().join("table.wal"),
    );
    let table = Table::open(config, WriterAccess::SingleProcess, Acknowledge::InLocalLog)
        .await
        .unwrap();
    table.put(b"a".to_vec(), b"1".to_vec()).await.unwrap();
    let flushed = table.flush().await.unwrap().unwrap();

    let (manifest, _) = manifest::load(backend.as_ref(), &cipher, "audit_log").await.unwrap();
    assert_eq!(manifest.sstables.len(), 1);
    let entry = &manifest.sstables[0];
    assert_eq!(entry.key, flushed.key);
    assert_eq!(entry.min_key, flushed.min_key);
    assert_eq!(entry.max_key, flushed.max_key);
    assert_eq!(entry.byte_len, flushed.byte_len);
    assert_eq!(entry.footer_len, flushed.footer_len);
    assert_eq!(entry.level, 0);
}

/// The whole point of sealing: an unauthorized reader of the raw bucket
/// object shouldn't see plaintext row data, and a real `Cipher` for this
/// table (right key) must be able to open what got flushed.
#[tokio::test]
async fn a_flushed_object_is_encrypted_and_decodes_back_to_the_same_rows() {
    let dir = tempfile::tempdir().unwrap();
    let backend = test_backend(dir.path());
    let cipher = test_cipher();
    let config = TableConfig::new(
        backend.clone(),
        cipher.clone(),
        "audit_log",
        dir.path().join("table.wal"),
    );
    let table = Table::open(config, WriterAccess::SingleProcess, Acknowledge::InLocalLog)
        .await
        .unwrap();
    table.put(b"a".to_vec(), b"secret value".to_vec()).await.unwrap();
    let flushed = table.flush().await.unwrap().unwrap();

    let (object, etag) = backend.get(&flushed.key).await.unwrap();
    assert!(etag.is_some());
    assert!(
        !object.windows(b"secret value".len()).any(|w| w == b"secret value"),
        "plaintext row content must not appear in the stored object"
    );

    let rows = sstable::read_all(&cipher, &flushed.key, None, &object).unwrap();
    assert_eq!(rows, vec![(b"a".to_vec(), MemValue::Put(b"secret value".to_vec()))]);
}

fn people_schema() -> Schema {
    Schema::new(vec![
        ColumnDef {
            name: "age".to_string(),
            kind: ValueKind::Int64,
        },
        ColumnDef {
            name: "name".to_string(),
            kind: ValueKind::Text,
        },
    ])
}

/// A flushed typed block's `column_stats` (fetched exactly the way a real
/// point lookup would -- via the footer's own `get_range`) must reflect the
/// actual min/max of what got written, which is the whole reason phase 4
/// exists: a future range scan can trust these without decoding the block.
#[tokio::test]
async fn a_flushed_typed_blocks_column_stats_reflect_its_rows() {
    let dir = tempfile::tempdir().unwrap();
    let backend = test_backend(dir.path());
    let cipher = test_cipher();
    let config = TableConfig::new(backend.clone(), cipher.clone(), "people", dir.path().join("table.wal"))
        .with_schema(people_schema());
    let table = Table::open(config, WriterAccess::SingleProcess, Acknowledge::InLocalLog)
        .await
        .unwrap();
    table
        .put_typed(b"a".to_vec(), vec![Value::Int64(30), Value::Text("charlie".into())])
        .await
        .unwrap();
    table
        .put_typed(b"b".to_vec(), vec![Value::Int64(10), Value::Text("alice".into())])
        .await
        .unwrap();
    table.flush().await.unwrap();

    let (manifest, _) = manifest::load(backend.as_ref(), &cipher, "people").await.unwrap();
    let entry = &manifest.sstables[0];
    let footer_offset = entry.byte_len - 8 - entry.footer_len;
    let sealed_footer = backend
        .get_range(&entry.key, footer_offset, entry.footer_len)
        .await
        .unwrap();
    let (_, block_index) = sstable::open_footer_bytes(&cipher, &entry.key, &sealed_footer).unwrap();
    assert_eq!(block_index.len(), 1);
    let stats = &block_index[0].column_stats;
    assert_eq!(stats[0].min, Some(Value::Int64(10)));
    assert_eq!(stats[0].max, Some(Value::Int64(30)));
    assert_eq!(stats[1].min, Some(Value::Text("alice".into())));
    assert_eq!(stats[1].max, Some(Value::Text("charlie".into())));
}

/// A schema-less table's blocks must not suddenly grow stats -- there's no
/// schema to have per-column stats about.
#[tokio::test]
async fn a_schema_less_tables_blocks_have_no_column_stats() {
    let dir = tempfile::tempdir().unwrap();
    let backend = test_backend(dir.path());
    let cipher = test_cipher();
    let table = open_table(dir.path()).await;
    table.put(b"a".to_vec(), b"1".to_vec()).await.unwrap();
    table.flush().await.unwrap();

    let (manifest, _) = manifest::load(backend.as_ref(), &cipher, "audit_log").await.unwrap();
    let entry = &manifest.sstables[0];
    let footer_offset = entry.byte_len - 8 - entry.footer_len;
    let sealed_footer = backend
        .get_range(&entry.key, footer_offset, entry.footer_len)
        .await
        .unwrap();
    let (_, block_index) = sstable::open_footer_bytes(&cipher, &entry.key, &sealed_footer).unwrap();
    assert!(block_index[0].column_stats.is_empty());
}

/// Regression test for the WAL-rotation clobber this crate used to have:
/// `Wal::rotate` always hands the live file off to the same fixed
/// `.rotating` sibling name, which is only safe if `Table` really does
/// serialize whole `flush()` calls (network I/O included) rather than just
/// the drain+rotate step. Without that, two concurrent
/// `flush()` calls could each rotate, with the second's rename silently
/// clobbering the first's still-in-flight backup -- a crash before the
/// first flush's manifest update completed would then lose that flush's
/// entire WAL generation permanently. This drives two real overlapping
/// flushes and checks both survive with every row intact.
#[tokio::test]
async fn two_concurrent_flushes_do_not_clobber_each_others_wal_rotation() {
    let dir = tempfile::tempdir().unwrap();
    let gate = PutGate::closed();
    let backend: Arc<dyn Backend> = Arc::new(FaultyPutCas {
        inner: test_backend(dir.path()),
        fail: false,
        gate: Some(Arc::clone(&gate)),
    });
    let cipher = test_cipher();
    let config = TableConfig::new(
        backend.clone(),
        cipher.clone(),
        "audit_log",
        dir.path().join("table.wal"),
    );
    let table = Arc::new(
        Table::open(config, WriterAccess::SingleProcess, Acknowledge::InLocalLog)
            .await
            .unwrap(),
    );
    table.put(b"a".to_vec(), b"1".to_vec()).await.unwrap();

    let table_1 = Arc::clone(&table);
    let flush_1 = tokio::spawn(async move { table_1.flush().await });
    // flush_1 has rotated the WAL and is now parked in its upload.
    gate.entered.acquire().await.unwrap().forget();

    // Lands on the fresh post-rotation memtable/WAL -- exactly what a
    // second flush would drain if it ran concurrently instead of waiting.
    table.put(b"b".to_vec(), b"2".to_vec()).await.unwrap();
    let table_2 = Arc::clone(&table);
    let flush_2 = tokio::spawn(async move { table_2.flush().await });
    // With the clock paused, a sleep ends only once no other task can make
    // progress and no file operation is in flight, however slow the machine:
    // flush_2 has gone as far as it can while flush_1 is still uploading.
    tokio::time::pause();
    tokio::time::sleep(Duration::from_millis(1)).await;
    tokio::time::resume();
    assert!(!flush_2.is_finished(), "flush_2 must wait for flush_1's entire call");
    assert_eq!(
        gate.entered.available_permits(),
        0,
        "flush_2 must not reach its own upload, so not rotate the WAL, while flush_1's is in flight"
    );
    gate.open.add_permits(1);

    let flushed_1 = flush_1.await.unwrap().unwrap();
    let flushed_2 = flush_2.await.unwrap().unwrap();
    let flushed_1 = flushed_1.expect("flush_1 had a row to flush");
    let flushed_2 = flushed_2.expect("flush_2 had a row to flush");
    assert_ne!(flushed_1.key, flushed_2.key, "each flush must produce its own SSTable");

    let (manifest, _) = manifest::load(backend.as_ref(), &cipher, "audit_log").await.unwrap();
    assert_eq!(
        manifest.sstables.len(),
        2,
        "both flushes' SSTables must be referenced, none lost to a clobbered rotation"
    );
    assert_eq!(table.get(b"a").await.unwrap(), Some(b"1".to_vec()));
    assert_eq!(table.get(b"b").await.unwrap(), Some(b"2".to_vec()));
}

/// `redb` keys are plain strings, so an older version could fill such a table.
#[tokio::test]
async fn rows_stored_under_a_root_no_longer_accepted_can_still_be_read() {
    let dir = tempfile::tempdir().unwrap();
    let backend: Arc<dyn Backend> = Arc::new(crate::local::LocalBackend::new(&crate::config::LocalParams::new(
        dir.path().join("bucket").to_string_lossy().into_owned(),
        crate::config::LocalEngine::Redb,
    )));
    let key = "a//b/sst/1700000000000-0123456789abcdef.sst".to_string();
    let rows = [(b"k".to_vec(), MemValue::Put(b"v".to_vec()))];
    let (object, meta) = sstable::build(&test_cipher(), &key, None, &rows.into(), 500).unwrap();
    assert_eq!(backend.put_cas(&key, object, None).await.unwrap(), Cas::Ok);
    let sstables = vec![ManifestEntry {
        key,
        min_key: meta.min_key,
        max_key: meta.max_key,
        byte_len: meta.byte_len,
        footer_len: meta.footer_len,
        level: 0,
        flushed_at_ms: 1_700_000_000_000,
    }];
    // Whatever other fields a manifest gets later, as an older version wrote it.
    let manifest = std::collections::BTreeMap::from([("sstables", sstables)]);
    assert_eq!(
        crate::payload::put_json(backend.as_ref(), "a//b/MANIFEST.json", &manifest, None, &test_cipher())
            .await
            .unwrap(),
        Cas::Ok
    );

    let config = TableConfig::new(backend, test_cipher(), "a//b", dir.path().join("table.wal"));
    let table = Table::open_read_only(config).await.unwrap();
    assert_eq!(table.get(b"k").await.unwrap(), Some(b"v".to_vec()));
}
