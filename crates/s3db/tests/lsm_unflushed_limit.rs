//! The rows of a `Table` that aren't flushed take a bounded amount of memory, however fast they are written and
//! whether or not they can be flushed, and no acknowledged one is lost or replaced by an older one for it.

use anyhow::Result;
use s3db::{
    Acknowledge, Backend, Cas, Cipher, DeleteOutcome, ErrorKind, LocalBackend, LocalEngine, LocalParams, Table,
    TableConfig, WriterAccess,
};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::Semaphore;

const KIB: usize = 1024;

/// A bucket whose SSTables can be turned down, or kept waiting.
#[derive(Debug)]
struct Bucket {
    inner: LocalBackend,
    is_full: AtomicBool,
    sent: AtomicUsize,
    let_through: Semaphore,
}

impl Bucket {
    fn new(dir: &Path) -> Arc<Self> {
        let root = dir.join("bucket").to_string_lossy().into_owned();
        Arc::new(Bucket {
            inner: LocalBackend::new(&LocalParams::new(root, LocalEngine::Redb)),
            is_full: AtomicBool::new(false),
            sent: AtomicUsize::new(0),
            let_through: Semaphore::new(Semaphore::MAX_PERMITS),
        })
    }

    fn set_full(&self, is_full: bool) {
        self.is_full.store(is_full, Ordering::SeqCst);
    }

    fn sent(&self) -> usize {
        self.sent.load(Ordering::SeqCst)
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
        if key.contains("/sst/") {
            self.sent.fetch_add(1, Ordering::SeqCst);
            self.let_through.acquire().await?.forget();
            anyhow::ensure!(!self.is_full.load(Ordering::SeqCst), "no space left in the bucket");
        }
        self.inner.put_cas(key, body, expected_etag).await
    }

    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        self.inner.delete(key).await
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

fn config(bucket: &Arc<Bucket>, dir: &Path) -> TableConfig {
    let cipher = Cipher::from_key(&[7; 32], Default::default());
    TableConfig::new(Arc::clone(bucket) as Arc<dyn Backend>, cipher, "t", dir.join("t.wal"))
}

async fn open(config: TableConfig) -> Table {
    Table::open(config, WriterAccess::SingleProcess, Acknowledge::InLocalLog)
        .await
        .unwrap()
}

fn key(n: usize) -> Vec<u8> {
    format!("{n:05}").into_bytes()
}

/// How many of the keys from zero are among the unflushed rows.
async fn unflushed(table: &Table, keys: usize) -> usize {
    let mut found = 0;
    for n in 0..keys {
        found += usize::from(table.get_unflushed(&key(n)).await.is_some());
    }
    found
}

#[track_caller]
fn assert_no_room(error: &anyhow::Error) {
    assert_eq!(ErrorKind::of(error), ErrorKind::Overloaded, "{error:#}");
    let text = format!("{error:#}");
    assert!(
        text.contains("max_unflushed_bytes") && text.contains("no space left"),
        "{text}"
    );
}

#[tokio::test]
async fn by_default_a_table_that_cannot_flush_stops_taking_rows() {
    const ROW: usize = 1024 * KIB;
    let dir = tempfile::tempdir().unwrap();
    let bucket = Bucket::new(dir.path());
    // Sealing so much takes a test build half a minute.
    let unsealed = || {
        let mut config = config(&bucket, dir.path());
        config.cipher = Cipher::disabled();
        config
    };
    let table = open(unsealed()).await;
    bucket.set_full(true);
    let mut taken = 0;
    let error = loop {
        assert!(taken <= 64, "took {taken} MiB");
        match table.put(key(taken), vec![taken as u8; ROW]).await {
            Ok(()) => taken += 1,
            Err(error) => break error,
        }
    };
    assert_no_room(&error);
    assert_eq!(taken, 64);
    assert_eq!(table.get(&key(taken)).await.unwrap(), None, "the refused row is there");

    bucket.set_full(false);
    table.put(key(taken), vec![taken as u8; ROW]).await.unwrap();
    drop(table);
    let table = open(unsealed()).await;
    for n in 0..=taken {
        assert_eq!(table.get(&key(n)).await.unwrap(), Some(vec![n as u8; ROW]), "{n}");
    }
}

#[tokio::test]
async fn writes_flush_by_themselves_if_nobody_does() {
    let dir = tempfile::tempdir().unwrap();
    let bucket = Bucket::new(dir.path());
    let table = open(config(&bucket, dir.path()).with_max_unflushed_bytes(64 * KIB)).await;
    for n in 0..100 {
        table.put(key(n), vec![n as u8; 4 * KIB]).await.unwrap();
        table.put(b"last".to_vec(), key(n)).await.unwrap();
        assert!(unflushed(&table, 100).await <= 16, "{n}");
    }
    assert!((6..=8).contains(&bucket.sent()), "{} flushes", bucket.sent());
    drop(table);
    let table = open(config(&bucket, dir.path())).await;
    for n in 0..100 {
        assert_eq!(table.get(&key(n)).await.unwrap(), Some(vec![n as u8; 4 * KIB]));
    }
    assert_eq!(table.get(b"last").await.unwrap(), Some(key(99)));
}

/// Rows of a few bytes take many times that.
#[tokio::test]
async fn small_rows_count_for_more_than_their_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let bucket = Bucket::new(dir.path());
    let table = open(config(&bucket, dir.path()).with_max_unflushed_bytes(16 * KIB)).await;
    for n in 0..400 {
        table.put(key(n), Vec::new()).await.unwrap();
    }
    assert!(bucket.sent() >= 2, "{} flushes", bucket.sent());
    assert_eq!(table.scan(None, None).await.unwrap().len(), 400);
}

#[tokio::test]
async fn writes_wait_for_a_slow_flush_once_there_is_no_room() {
    const WRITES: usize = 40;
    let dir = tempfile::tempdir().unwrap();
    let bucket = Bucket::new(dir.path());
    let table = Arc::new(open(config(&bucket, dir.path()).with_max_unflushed_bytes(64 * KIB)).await);
    bucket.let_through.forget_permits(Semaphore::MAX_PERMITS);
    let writes: Vec<_> = (0..WRITES)
        .map(|n| {
            let table = Arc::clone(&table);
            tokio::spawn(async move { table.put(key(n), vec![n as u8; 4 * KIB]).await })
        })
        .collect();
    let flush_has_begun = async {
        while bucket.sent() == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    let begun = tokio::time::timeout(Duration::from_secs(20), flush_has_begun).await;
    begun.expect("nothing flushes");
    tokio::time::sleep(Duration::from_millis(200)).await;
    // Those of the flush under way count too: they are still in memory.
    assert_eq!(unflushed(&table, WRITES).await, 16);
    assert_eq!(writes.iter().filter(|write| write.is_finished()).count(), 16);

    bucket.let_through.add_permits(Semaphore::MAX_PERMITS);
    for write in writes {
        write.await.unwrap().unwrap();
    }
    for n in 0..WRITES {
        assert_eq!(table.get(&key(n)).await.unwrap(), Some(vec![n as u8; 4 * KIB]));
    }
}

/// With a request each, the last one would wait for as many of a store that doesn't answer.
#[tokio::test]
async fn writes_that_wait_for_the_same_flush_fail_with_it() {
    let dir = tempfile::tempdir().unwrap();
    let bucket = Bucket::new(dir.path());
    let table = Arc::new(open(config(&bucket, dir.path()).with_max_unflushed_bytes(8 * KIB)).await);
    table.put(key(0), vec![0; 8 * KIB]).await.unwrap();
    bucket.set_full(true);
    bucket.let_through.forget_permits(Semaphore::MAX_PERMITS);
    let writes: Vec<_> = (1..20)
        .map(|n| {
            let table = Arc::clone(&table);
            tokio::spawn(async move { table.put(key(n), vec![1; KIB]).await })
        })
        .collect();
    tokio::time::sleep(Duration::from_millis(300)).await;
    bucket.let_through.add_permits(Semaphore::MAX_PERMITS);
    for write in writes {
        assert_no_room(&write.await.unwrap().unwrap_err());
    }
    assert_eq!(bucket.sent(), 1);

    // Nor does that failure count once a flush has worked.
    bucket.set_full(false);
    for n in 1..40 {
        table.put(key(n), vec![1; KIB]).await.unwrap();
    }
}

/// A row that no flush can encode would otherwise keep its table from ever flushing again.
#[tokio::test]
async fn unflushed_rows_can_be_deleted_without_room() {
    let dir = tempfile::tempdir().unwrap();
    let bucket = Bucket::new(dir.path());
    let small = || config(&bucket, dir.path()).with_max_unflushed_bytes(16 * KIB);
    let table = open(small()).await;
    bucket.set_full(true);
    for n in 0..4 {
        table.put(key(n), vec![1; 4 * KIB]).await.unwrap();
    }
    // The failed flush leaves the rows apart from those that are written next.
    assert_no_room(&table.put(key(9), vec![1; KIB]).await.unwrap_err());
    assert_no_room(&table.delete(key(9)).await.unwrap_err());
    table.delete(key(0)).await.unwrap();
    // Which leaves some.
    table.put(key(4), vec![1; 4 * KIB]).await.unwrap();
    assert_no_room(&table.put(key(4), vec![1; 5 * KIB]).await.unwrap_err());
    table.flush().await.unwrap_err();
    assert_eq!(table.get(&key(0)).await.unwrap(), None);
    drop(table);

    let table = open(small()).await;
    assert_eq!(unflushed(&table, 5).await, 5);
    bucket.set_full(false);
    table.put(key(1), vec![2; 4 * KIB]).await.unwrap();
    table.flush().await.unwrap();
    assert_eq!(table.get(&key(0)).await.unwrap(), None);
    assert_eq!(table.get(&key(1)).await.unwrap(), Some(vec![2; 4 * KIB]));
    assert_eq!(table.get(&key(2)).await.unwrap(), Some(vec![1; 4 * KIB]));
}

/// They are in the log as `Unconfirmed` ones, up to the limit, and the first over it is in neither.
#[tokio::test]
async fn writes_acknowledged_in_the_bucket_have_the_limit_too() {
    let dir = tempfile::tempdir().unwrap();
    let bucket = Bucket::new(dir.path());
    let table = Table::open(
        config(&bucket, dir.path()).with_max_unflushed_bytes(4 * KIB),
        WriterAccess::SingleProcess,
        Acknowledge::InBucket,
    )
    .await
    .unwrap();
    bucket.set_full(true);
    for n in 0..4 {
        let error = table.put(key(n), vec![1; KIB]).await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Unconfirmed, "{error:#}");
    }
    assert_no_room(&table.put(key(4), vec![1; KIB]).await.unwrap_err());
    bucket.set_full(false);
    table.put(key(5), vec![1; KIB]).await.unwrap();
    let rows = table.scan(None, None).await.unwrap();
    let keys: Vec<_> = rows.into_iter().map(|(key, _)| key).collect();
    assert_eq!(keys, [0, 1, 2, 3, 5].map(key));
}

/// Any row can be written, also one larger than the limit, and a table never waits for room that can't be.
#[tokio::test]
async fn one_row_can_be_larger_than_the_limit() {
    let dir = tempfile::tempdir().unwrap();
    let bucket = Bucket::new(dir.path());
    let table = open(config(&bucket, dir.path()).with_max_unflushed_bytes(1)).await;
    for n in 0..3 {
        table.put(key(n), vec![1; KIB]).await.unwrap();
    }
    assert!(table.should_flush().await);
    assert_eq!(table.scan(None, None).await.unwrap().len(), 3);
}

#[tokio::test]
async fn a_limit_of_nothing_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let none = config(&Bucket::new(dir.path()), dir.path()).with_max_unflushed_bytes(0);
    let opened = Table::open(none, WriterAccess::SingleProcess, Acknowledge::InLocalLog).await;
    assert_eq!(ErrorKind::of(&opened.err().unwrap()), ErrorKind::InvalidInput);
}
