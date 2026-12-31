//! What `Table`'s range scans return, and what they fetch to find it.

use anyhow::Result;
use s3db::{
    Acknowledge, Backend, Cas, Cipher, ColumnDef, DeleteOutcome, LocalBackend, LocalEngine, LocalParams, Predicate,
    Schema, Table, TableConfig, Value, ValueKind, WriterAccess,
};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

/// Counts the partial reads that reach the bucket, and what they bring.
#[derive(Debug)]
struct Counting {
    inner: Arc<dyn Backend>,
    ranges: AtomicUsize,
    bytes: AtomicUsize,
}

impl Counting {
    #[allow(deprecated)]
    fn new(dir: &Path) -> Arc<Self> {
        Arc::new(Counting {
            inner: Arc::new(LocalBackend::new(&LocalParams::new(
                dir.join("bucket").to_string_lossy().into_owned(),
                LocalEngine::Files,
            ))),
            ranges: AtomicUsize::new(0),
            bytes: AtomicUsize::new(0),
        })
    }
}

#[async_trait::async_trait]
impl Backend for Counting {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.inner.get(key).await
    }

    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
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
        self.ranges.fetch_add(1, Ordering::SeqCst);
        self.bytes.fetch_add(len as usize, Ordering::SeqCst);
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

/// A table of one `Int64` column, two rows to a block.
async fn numbers(backend: Arc<Counting>, dir: &Path) -> Table {
    let cipher = Cipher::derive("lsm scan passphrase", &[7u8; 16]).unwrap();
    let schema = Schema::new(vec![ColumnDef::new("n", ValueKind::Int64)]);
    let config = TableConfig::new(backend, cipher, "t", dir.join("t.wal"))
        .with_schema(schema)
        .with_rows_per_block(2);
    Table::open(config, WriterAccess::SingleProcess, Acknowledge::InLocalLog)
        .await
        .unwrap()
}

async fn flush_rows(table: &Table, rows: &[(&str, i64)]) {
    for (key, n) in rows {
        table
            .put_typed(key.as_bytes().to_vec(), vec![Value::Int64(*n)])
            .await
            .unwrap();
    }
    table.flush().await.unwrap().unwrap();
}

async fn below(table: &Table, n: i64) -> Vec<(String, i64)> {
    let found = table
        .scan_typed_where(None, None, &[Predicate::Lt(0, Value::Int64(n))])
        .await
        .unwrap();
    found
        .into_iter()
        .map(|(key, row)| match row[..] {
            [Value::Int64(n)] => (String::from_utf8(key).unwrap(), n),
            _ => panic!("not a row of this table: {row:?}"),
        })
        .collect()
}

#[tokio::test]
async fn a_filtered_scan_never_returns_a_value_a_later_flush_replaced() {
    let dir = tempfile::tempdir().unwrap();
    let table = numbers(Counting::new(dir.path()), dir.path()).await;
    flush_rows(&table, &[("a", 10), ("k", 30), ("z", 20)]).await;
    // No row of this block matches, but it replaces one that would.
    flush_rows(&table, &[("k", 50)]).await;
    assert_eq!(below(&table, 40).await, [("a".into(), 10), ("z".into(), 20)]);

    // Same with a deletion: the live row next to it gives the block bounds
    // that say nothing about the deleted one.
    table.delete(b"a".to_vec()).await.unwrap();
    flush_rows(&table, &[("b", 60)]).await;
    assert_eq!(below(&table, 40).await, [("z".into(), 20)]);

    flush_rows(&table, &[("k", 35)]).await;
    assert_eq!(below(&table, 40).await, [("k".into(), 35), ("z".into(), 20)]);
}

#[tokio::test]
async fn a_filtered_scan_still_skips_blocks_that_replace_nothing_it_read() {
    let dir = tempfile::tempdir().unwrap();
    let backend = Counting::new(dir.path());
    let table = numbers(backend.clone(), dir.path()).await;
    // Two blocks; only the first can match.
    flush_rows(&table, &[("a", 1), ("b", 2), ("m", 100), ("n", 101)]).await;
    // Replaces rows of a block that was itself skipped.
    flush_rows(&table, &[("m", 200), ("n", 201)]).await;

    backend.ranges.store(0, Ordering::SeqCst);
    assert_eq!(below(&table, 40).await, [("a".into(), 1), ("b".into(), 2)]);
    assert_eq!(
        backend.ranges.load(Ordering::SeqCst),
        3,
        "expected both footers and the one block that can match"
    );
}

#[tokio::test]
async fn a_scan_whose_bounds_hold_nothing_is_empty() {
    let dir = tempfile::tempdir().unwrap();
    let table = numbers(Counting::new(dir.path()), dir.path()).await;
    // Rows on both sides of a flush: each has its own bounds check.
    flush_rows(&table, &[("a", 1), ("m", 2), ("z", 3)]).await;
    table.put_typed(b"n".to_vec(), vec![Value::Int64(4)]).await.unwrap();

    for (start, end) in [(b"z", b"a"), (b"n", b"m"), (b"m", b"m")] {
        let (start, end) = (Some(&start[..]), Some(&end[..]));
        assert_eq!(table.scan(start, end).await.unwrap(), []);
        assert_eq!(table.scan_typed(start, end).await.unwrap(), []);
        assert_eq!(table.scan_typed_where(start, end, &[]).await.unwrap(), []);
    }
}

/// Bytes that no compression makes smaller.
fn noise(len: usize, mut seed: u64) -> Vec<u8> {
    let mut next = || {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        (seed >> 56) as u8
    };
    (0..len).map(|_| next()).collect()
}

#[tokio::test]
async fn reading_one_large_row_does_not_fetch_all_the_others() {
    const KIB: usize = 1024;
    let dir = tempfile::tempdir().unwrap();
    let backend = Counting::new(dir.path());
    let cipher = Cipher::derive("lsm scan passphrase", &[7u8; 16]).unwrap();
    let config = TableConfig::new(backend.clone(), cipher, "t", dir.path().join("t.wal"));
    let table = Table::open(config, WriterAccess::SingleProcess, Acknowledge::InLocalLog)
        .await
        .unwrap();
    // The third one is over any budget by itself, between two that aren't.
    let sizes = [
        300 * KIB,
        300 * KIB,
        2048 * KIB,
        300 * KIB,
        300 * KIB,
        300 * KIB,
        300 * KIB,
    ];
    let rows: Vec<_> = (0u8..)
        .zip(sizes)
        .map(|(i, len)| (vec![i], noise(len, i.into())))
        .collect();

    for merged in [false, true] {
        for (key, value) in &rows {
            table.put(key.clone(), value.clone()).await.unwrap();
        }
        table.flush().await.unwrap().unwrap();
        if merged {
            table.compact().await.unwrap();
        }
        for (key, value) in &rows {
            backend.bytes.store(0, Ordering::SeqCst);
            assert_eq!(table.get(key).await.unwrap().as_ref(), Some(value));
            // A byte takes up to two once encoded.
            let most = 2 * value.len().max(KIB * KIB) + 64 * KIB;
            let fetched = backend.bytes.load(Ordering::SeqCst);
            assert!(fetched <= most, "{fetched} bytes for a row of {}", value.len());
        }
        assert_eq!(table.scan(None, None).await.unwrap(), rows);
    }
}
