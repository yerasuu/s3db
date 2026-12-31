//! Following a log that others never stop writing to.

use crate::bucket::Memory;
use crate::commit::{WAIT, one, read};
use crate::open::{create, open, open_with};
use anyhow::Result;
use s3db::db::{Database, Options};
use s3db::{Backend, Cas, DeleteOutcome, ErrorKind};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

const LOG: &str = "app/main/log/";
/// More than anybody has to read here.
const MOST: u64 = 6000;

/// The connection of a handle that is slower than those who write: for each record that it asks for there are
/// `pace` more by the time that it gets it, up to `most` in all. After that whoever still reads gets to the end.
struct Busy {
    inner: Arc<dyn Backend>,
    writer: Database,
    pace: u64,
    most: u64,
    written: AtomicU64,
    /// Whether the listings have no record.
    hides: bool,
    /// Runs before the next listing of the log.
    before_listing: Mutex<Option<futures::future::BoxFuture<'static, ()>>>,
}

impl std::fmt::Debug for Busy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Busy")
    }
}

impl Busy {
    async fn over(inner: &Arc<dyn Backend>, pace: u64, most: u64, hides: bool) -> Arc<Self> {
        Arc::new(Busy {
            inner: Arc::clone(inner),
            writer: writer(inner).await,
            pace,
            most,
            written: AtomicU64::new(0),
            hides,
            before_listing: Mutex::default(),
        })
    }
}

/// One whose commits don't wait for each other.
async fn writer(backend: &Arc<dyn Backend>) -> Database {
    let options = Options::default().with_batch_wait(Duration::ZERO);
    open_with(Arc::clone(backend), options).await.unwrap()
}

#[async_trait::async_trait]
impl Backend for Busy {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    async fn hides_nested_keys(&self) -> Result<bool> {
        self.inner.hides_nested_keys().await
    }

    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        if key.starts_with(LOG) {
            for _ in 0..self.pace {
                let number = self.written.fetch_add(1, Ordering::Relaxed);
                if number < self.most {
                    self.writer.commit(one("t", "busy", "x"), WAIT).await.unwrap();
                }
            }
        }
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
        if prefix == LOG {
            let first = self.before_listing.lock().unwrap().take();
            if let Some(first) = first {
                first.await;
            }
        }
        let mut listed = self.inner.list_prefix(prefix).await?;
        listed.retain(|(key, _)| !self.hides || !key.starts_with(LOG));
        Ok(listed)
    }

    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.inner.get_range(key, offset, len).await
    }
}

/// A database with `count` records, the last of which writes the row `last`.
pub async fn with_records(count: u64) -> (Arc<dyn Backend>, Database) {
    let backend: Arc<dyn Backend> = Arc::new(Memory::default());
    create(Arc::clone(&backend))
        .await
        .unwrap()
        .create_table("t", WAIT)
        .await
        .unwrap();
    let database = writer(&backend).await;
    for _ in 2..count {
        database.commit(one("t", "k", "v"), WAIT).await.unwrap();
    }
    let last = database.commit(one("t", "last", "there"), WAIT).await.unwrap();
    assert_eq!(last.lsn(), count);
    (backend, database)
}

/// Without the end that each of them had when it was called they would go on for as long as anybody writes.
#[tokio::test(start_paused = true)]
async fn reading_ends_while_others_never_stop_writing() {
    for (behind_by, pace) in [(2, 1), (2, 5), (300, 1), (300, 3)] {
        let (backend, _) = with_records(behind_by).await;
        let what = format!("{behind_by} behind, {pace} at a time");
        let busy = Busy::over(&backend, pace, MOST, false).await;
        let opened = open(busy.clone()).await.unwrap();
        let first = opened.snapshot();
        assert_eq!(read(&first, "t", "last").await.unwrap(), "there", "{what}");
        assert!(
            busy.written.load(Ordering::Relaxed) < MOST,
            "{what}: it read all there was"
        );

        let before = busy.writer.commit(one("t", "last", "again"), WAIT).await.unwrap();
        let latest = opened.latest().await.unwrap();
        assert!(latest.lsn() >= before.lsn(), "{what}");
        assert_eq!(read(&latest, "t", "last").await.unwrap(), "again", "{what}");
        assert!(
            busy.written.load(Ordering::Relaxed) < MOST,
            "{what}: it read all there was"
        );
    }
}

/// A listing may leave keys out, and a commit that isn't shown for that would be lost without a word.
#[tokio::test(start_paused = true)]
async fn a_listing_without_records_hides_no_commit() {
    let (backend, database) = with_records(2).await;
    let busy = Busy::over(&backend, 1, MOST, true).await;
    let opened = open(busy).await.unwrap();
    for number in 0..400 {
        database
            .commit(one("t", "last", &number.to_string()), WAIT)
            .await
            .unwrap();
    }
    let confirmed = database.snapshot().lsn();
    let latest = opened.latest().await.unwrap();
    assert!(latest.lsn() >= confirmed, "{} of {confirmed}", latest.lsn());
    assert_eq!(read(&latest, "t", "last").await.unwrap(), "399");
}

/// Stopping before the end is no reason to pass over a record that was lost.
#[tokio::test(start_paused = true)]
async fn a_lost_record_is_found_while_others_write() {
    let (backend, database) = with_records(40).await;
    let busy = Busy::over(&backend, 0, 0, false).await;
    let _ = backend.delete(&crate::log::key(30)).await.unwrap();
    *busy.before_listing.lock().unwrap() = Some(Box::pin(async move {
        for _ in 0..5 {
            database.commit(one("t", "k", "w"), WAIT).await.unwrap();
        }
    }));
    let error = open(busy.clone()).await.unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");
    assert!(format!("{error:#}").contains(&crate::log::key(30)), "{error:#}");
    assert!(busy.before_listing.lock().unwrap().is_none());
}
