//! What the `Ok` and the errors of a write to a table opened with
//! [`Acknowledge::InBucket`] mean.

use crate::store::{Answer, Op, Store};
use anyhow::Result;
use s3db::lsm::tick;
use s3db::{
    Acknowledge, Cipher, ColumnDef, ErrorKind, LsmMaintenanceConfig, MemValue, Schema, SecondaryLsmIndex, Table,
    TableConfig, Value, ValueKind, WriterAccess, WriterLease,
};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

const MANIFEST: &str = "MANIFEST.json";

struct Bucket {
    store: Arc<Store>,
    dir: tempfile::TempDir,
}

impl Bucket {
    fn new() -> Self {
        Bucket {
            store: Arc::new(Store::default()),
            dir: tempfile::tempdir().unwrap(),
        }
    }

    fn log(&self, host: &str) -> PathBuf {
        self.dir.path().join(format!("{host}.wal"))
    }

    fn config(&self, host: &str) -> TableConfig {
        TableConfig::new(self.store.clone(), Cipher::disabled(), "t", self.log(host))
    }

    async fn open(&self, host: &str) -> Arc<Table> {
        let table = Table::open(self.config(host), WriterAccess::SingleProcess, Acknowledge::InBucket).await;
        Arc::new(table.unwrap())
    }

    /// What is left if every machine is lost.
    async fn published(&self, key: &str) -> Option<Vec<u8>> {
        let reader = Table::open_read_only(self.config("none")).await.unwrap();
        reader.get(key.as_bytes()).await.unwrap()
    }

    fn refuse_writes(&self, refuse: bool) {
        self.store.refuses_writes.store(refuse, Ordering::Relaxed);
    }
}

async fn put(table: &Table, key: &str) -> Result<()> {
    table.put(key.into(), b"v".to_vec()).await
}

fn spawn_put(table: &Arc<Table>, key: String) -> tokio::task::JoinHandle<Result<()>> {
    let table = table.clone();
    tokio::spawn(async move { put(&table, &key).await })
}

/// Until the write of `key` is in the log.
async fn wait_logged(table: &Table, key: &str) {
    let logged = async {
        while table.get_unflushed(key.as_bytes()).await.is_none() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    };
    let waited = tokio::time::timeout(Duration::from_secs(10), logged).await;
    waited.unwrap_or_else(|_| panic!("{key} was never logged"));
}

fn assert_kind(answer: Result<()>, kind: ErrorKind) -> String {
    let error = answer.expect_err("acknowledged a write that isn't in the bucket");
    assert_eq!(ErrorKind::of(&error), kind, "{error:#}");
    format!("{error:#}")
}

#[tokio::test]
async fn an_ok_outlives_the_machine() {
    let bucket = Bucket::new();
    let table = bucket.open("a").await;
    put(&table, "k").await.unwrap();
    assert_eq!(bucket.published("k").await, Some(b"v".to_vec()));
    table.delete(b"k".to_vec()).await.unwrap();
    assert_eq!(bucket.published("k").await, None);
    assert!(table.is_empty().await);
}

#[tokio::test]
async fn an_ok_for_a_typed_row_outlives_the_machine() {
    let bucket = Bucket::new();
    let config = |host| {
        let schema = Schema::new(vec![ColumnDef::new("n", ValueKind::Int64)]);
        bucket.config(host).with_schema(schema)
    };
    let table = Table::open(config("a"), WriterAccess::SingleProcess, Acknowledge::InBucket);
    let table = table.await.unwrap();
    table.put_typed(b"k".to_vec(), vec![Value::Int64(7)]).await.unwrap();
    let reader = Table::open_read_only(config("none")).await.unwrap();
    assert_eq!(reader.get_typed(b"k").await.unwrap(), Some(vec![Value::Int64(7)]));
}

#[tokio::test]
async fn an_ok_for_an_index_entry_outlives_the_machine() {
    let bucket = Bucket::new();
    let index = SecondaryLsmIndex::open(bucket.config("a"), WriterAccess::SingleProcess, Acknowledge::InBucket);
    let index = index.await.unwrap();
    let reader = SecondaryLsmIndex::open_read_only(bucket.config("none")).await.unwrap();
    index.put(b"red", b"1").await.unwrap();
    assert_eq!(reader.lookup(b"red").await.unwrap(), vec![b"1".to_vec()]);
    index.delete(b"red", b"1").await.unwrap();
    assert!(reader.lookup(b"red").await.unwrap().is_empty());

    bucket.refuse_writes(true);
    assert_kind(index.put(b"red", b"2").await, ErrorKind::Unconfirmed);
    assert_kind(index.delete(b"red", b"1").await, ErrorKind::Unconfirmed);
}

#[tokio::test]
async fn a_write_waits_for_the_manifest_and_those_meanwhile_share_the_next_flush() {
    let bucket = Bucket::new();
    let table = bucket.open("a").await;
    let before = bucket.store.writes.load(Ordering::Relaxed);
    bucket.store.hold_next(Op::Put, MANIFEST);
    let first = spawn_put(&table, "first".into());
    bucket.store.wait_held().await;
    let others: Vec<_> = (0..100).map(|i| spawn_put(&table, format!("k{i}"))).collect();
    for i in 0..others.len() {
        wait_logged(&table, &format!("k{i}")).await;
    }
    assert!(!first.is_finished(), "acknowledged before the manifest listed it");
    assert!(others.iter().all(|other| !other.is_finished()));
    assert_eq!(bucket.published("first").await, None);

    bucket.store.let_go();
    first.await.unwrap().unwrap();
    for (i, other) in others.into_iter().enumerate() {
        other.await.unwrap().unwrap();
        assert!(bucket.published(&format!("k{i}")).await.is_some());
    }
    // An SSTable and a manifest for each of the two flushes.
    assert_eq!(bucket.store.writes.load(Ordering::Relaxed) - before, 4);
}

#[tokio::test]
async fn a_write_that_fails_may_still_be_published_and_says_so() {
    let bucket = Bucket::new();
    let table = bucket.open("a").await;
    bucket.refuse_writes(true);
    let error = assert_kind(put(&table, "failed").await, ErrorKind::Unconfirmed);
    assert!(
        error.contains("may still publish it") && error.contains("the store is down"),
        "{error}"
    );
    assert_kind(table.delete(b"gone".to_vec()).await, ErrorKind::Unconfirmed);
    assert_eq!(table.get(b"failed").await.unwrap(), Some(b"v".to_vec()));
    assert_eq!(bucket.published("failed").await, None);

    bucket.refuse_writes(false);
    put(&table, "next").await.unwrap();
    assert_eq!(bucket.published("failed").await, Some(b"v".to_vec()));
}

/// Each would otherwise wait for all the ones before it to find out on their own.
#[tokio::test]
async fn writes_that_shared_a_failed_flush_share_its_error() {
    let bucket = Bucket::new();
    let table = bucket.open("a").await;
    bucket.store.hold_next(Op::Put, MANIFEST);
    let first = spawn_put(&table, "first".into());
    bucket.store.wait_held().await;
    let others: Vec<_> = (0..20).map(|i| spawn_put(&table, format!("k{i}"))).collect();
    for i in 0..others.len() {
        wait_logged(&table, &format!("k{i}")).await;
    }
    let before = bucket.store.writes.load(Ordering::Relaxed);
    bucket.refuse_writes(true);
    bucket.store.let_go();
    assert_kind(first.await.unwrap(), ErrorKind::Unconfirmed);
    for other in others {
        let error = assert_kind(other.await.unwrap(), ErrorKind::Unconfirmed);
        assert!(error.contains("the store is down"), "{error}");
    }
    // The manifest of the first flush, and the SSTable of the only other one.
    assert_eq!(bucket.store.writes.load(Ordering::Relaxed) - before, 2);
}

#[tokio::test]
async fn a_write_whose_answer_got_lost_is_not_said_to_have_failed() {
    let bucket = Bucket::new();
    let table = bucket.open("a").await;
    bucket.store.answer_next(MANIFEST, Answer::Lost);
    assert_kind(put(&table, "k").await, ErrorKind::Unconfirmed);
    assert_eq!(bucket.published("k").await, Some(b"v".to_vec()));
    put(&table, "k2").await.unwrap();
    assert_eq!(bucket.published("k").await, Some(b"v".to_vec()));
}

#[tokio::test]
async fn a_replaced_writer_is_told_that_its_write_will_not_be_published() {
    let bucket = Bucket::new();
    let a = bucket.open("a").await;
    let b = bucket.open("b").await;
    put(&b, "k").await.unwrap();

    let error = assert_kind(put(&a, "mine").await, ErrorKind::Conflict);
    assert!(error.contains("read_log"), "{error}");
    // Refused before it reaches the log.
    assert_kind(put(&a, "late").await, ErrorKind::Conflict);
    drop(a);
    let rows = Table::read_log(&bucket.config("a")).await.unwrap().rows;
    assert_eq!(rows.get(b"mine".as_slice()), Some(&MemValue::Put(b"v".to_vec())));
    assert_eq!(rows.get(b"late".as_slice()), None);
    assert_eq!(bucket.published("mine").await, None);
}

/// Its manifest had been sent, so nothing says that it didn't land.
#[tokio::test]
async fn a_writer_replaced_while_it_published_is_not_told_that_it_failed() {
    let bucket = Bucket::new();
    let a = bucket.open("a").await;
    bucket.store.hold_next(Op::Put, MANIFEST);
    let write = spawn_put(&a, "k".into());
    bucket.store.wait_held().await;
    let _b = bucket.open("b").await;
    bucket.store.let_go();
    let error = assert_kind(write.await.unwrap(), ErrorKind::Unconfirmed);
    assert!(error.contains("another writer has the table"), "{error}");
}

#[tokio::test]
async fn an_expired_lease_refuses_a_write_before_it_is_logged() {
    let bucket = Bucket::new();
    let ttl = Duration::from_millis(300);
    let lease = WriterLease::acquire(bucket.store.as_ref(), &Cipher::disabled(), "t", "a", ttl).await;
    let access = WriterAccess::Leased(lease.unwrap());
    let table = Table::open(bucket.config("a"), access, Acknowledge::InBucket)
        .await
        .unwrap();
    tokio::time::sleep(ttl * 2).await;
    assert_kind(put(&table, "k").await, ErrorKind::Conflict);
    assert_eq!(table.get_unflushed(b"k").await, None);
}

#[tokio::test]
async fn a_write_dropped_halfway_holds_up_nobody_and_goes_out_with_the_next() {
    let bucket = Bucket::new();
    let table = bucket.open("a").await;
    bucket.store.hold_next(Op::Put, MANIFEST);
    let dropped = spawn_put(&table, "dropped".into());
    bucket.store.wait_held().await;
    let waiting = spawn_put(&table, "waiting".into());
    wait_logged(&table, "waiting").await;
    dropped.abort();
    assert!(dropped.await.unwrap_err().is_cancelled());
    let waited = tokio::time::timeout(Duration::from_secs(10), waiting).await;
    waited.expect("nobody took over the flush").unwrap().unwrap();
    assert!(bucket.published("waiting").await.is_some());
    assert!(bucket.published("dropped").await.is_some());
}

#[tokio::test]
async fn a_full_manifest_fails_every_write_until_a_tick_makes_room() {
    let bucket = Bucket::new();
    let table = bucket.open("a").await;
    // The longest there can be, for the manifest to fill up soon.
    let key = |i: usize| format!("{i:04096}");
    let mut written = 0;
    let error = loop {
        assert!(written < 40, "the manifest never filled up");
        match put(&table, &key(written)).await {
            Ok(()) => written += 1,
            full => break assert_kind(full, ErrorKind::Unconfirmed),
        }
    };
    assert!(error.contains("compact the table"), "{error}");
    let error = assert_kind(table.delete(key(written + 1).into()).await, ErrorKind::Unconfirmed);
    assert!(error.contains("compact the table"), "{error}");
    assert_eq!(bucket.published(&key(written)).await, None);

    let report = tick(&table, &LsmMaintenanceConfig::default()).await.unwrap();
    assert_eq!(report.compaction.unwrap().sstables_before, written);
    assert_eq!(report.flushed.unwrap().row_count, 2);
    for i in 0..=written {
        assert!(bucket.published(&key(i)).await.is_some(), "{i}");
    }
    put(&table, "k").await.unwrap();
}

/// Nothing else would publish it if no more writes came.
#[tokio::test]
async fn a_tick_publishes_what_a_failed_write_left() {
    let bucket = Bucket::new();
    let table = bucket.open("a").await;
    bucket.refuse_writes(true);
    assert_kind(put(&table, "k").await, ErrorKind::Unconfirmed);
    bucket.refuse_writes(false);
    let report = tick(&table, &LsmMaintenanceConfig::default()).await.unwrap();
    assert_eq!(report.flushed.unwrap().row_count, 1);
    assert!(bucket.published("k").await.is_some());
}

#[tokio::test]
async fn the_local_log_acknowledges_without_the_bucket() {
    let bucket = Bucket::new();
    let table = Table::open(bucket.config("a"), WriterAccess::SingleProcess, Acknowledge::InLocalLog);
    let table = table.await.unwrap();
    bucket.refuse_writes(true);
    put(&table, "k").await.unwrap();
    table.delete(b"k2".to_vec()).await.unwrap();
    assert!(!table.should_flush().await);
    assert_eq!(bucket.published("k").await, None);
}
