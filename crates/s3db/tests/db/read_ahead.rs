//! Records are read several at once, and applied one by one in their order.

use crate::bucket::{Link, Mishap};
use crate::busy::with_records;
use crate::checkpoint::overwrite;
use crate::commit::{WAIT, one, read};
use crate::log::key;
use crate::open::open;
use crate::store::{Fault, Op, Store};
use anyhow::Result;
use s3db::{Backend, Cas, DeleteOutcome, ErrorKind};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::Semaphore;
use tokio::time::Instant;

const LATENCY: Duration = Duration::from_millis(100);

/// Counts how many objects are asked for at once, of which it takes only so many.
#[derive(Debug)]
struct Crowd {
    inner: Arc<dyn Backend>,
    now: AtomicUsize,
    most: AtomicUsize,
    permits: Semaphore,
}

impl Crowd {
    fn over(inner: Arc<dyn Backend>, permits: usize) -> Arc<Self> {
        Arc::new(Crowd {
            inner,
            now: AtomicUsize::new(0),
            most: AtomicUsize::new(0),
            permits: Semaphore::new(permits),
        })
    }
}

struct Asked<'a>(&'a AtomicUsize);

impl Drop for Asked<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

#[async_trait::async_trait]
impl Backend for Crowd {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    async fn hides_nested_keys(&self) -> Result<bool> {
        self.inner.hides_nested_keys().await
    }

    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        let _permit = self.permits.acquire().await.unwrap();
        let now = self.now.fetch_add(1, Ordering::Relaxed) + 1;
        self.most.fetch_max(now, Ordering::Relaxed);
        // Also if nobody waits for it any more.
        let _asked = Asked(&self.now);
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
        self.inner.get_range(key, offset, len).await
    }
}

/// One after another they would take a round trip each.
#[tokio::test(start_paused = true)]
async fn whoever_is_far_behind_does_not_wait_for_each_record() {
    const RECORDS: u32 = 200;
    let (backend, database) = with_records(2).await;
    let link = Link::new(backend, |_, _| (LATENCY, Mishap::None));
    let crowd = Crowd::over(link.clone(), 1000);
    let behind = open(crowd.clone()).await.unwrap();
    // With nothing new it is still a single request.
    let (before, start) = (link.requests(), Instant::now());
    behind.latest().await.unwrap();
    assert_eq!((link.requests() - before, start.elapsed().as_millis()), (1, 100));

    for number in 1..=RECORDS {
        let batch = one("t", "k", &number.to_string());
        database.commit(batch, WAIT).await.unwrap();
    }
    let opens = async {
        let start = Instant::now();
        let opened = open(crowd.clone()).await.unwrap();
        (opened.snapshot(), start.elapsed())
    };
    let opened = opens.await;
    crowd.most.store(0, Ordering::Relaxed);
    let (before, start) = (link.requests(), Instant::now());
    let caught_up = behind.latest().await.unwrap();
    let (requests, elapsed) = (link.requests() - before, start.elapsed());
    for (snapshot, elapsed) in [opened, (caught_up, elapsed)] {
        assert_eq!(snapshot.lsn(), u64::from(RECORDS) + 2);
        assert_eq!(read(&snapshot, "t", "k").await.unwrap(), RECORDS.to_string());
        assert!(elapsed < LATENCY * RECORDS / 5, "{elapsed:?}");
    }
    // As many as are held in memory before their turn.
    assert_eq!(crowd.most.load(Ordering::Relaxed), 16);
    assert!(requests < RECORDS as usize + 20, "{requests}");
}

/// What comes after it was read already, and has no say.
#[tokio::test(start_paused = true)]
async fn a_gap_or_an_error_ends_it_at_its_place() {
    const COUNT: u64 = 60;
    for damaged in [false, true] {
        let (backend, database) = with_records(2).await;
        // Without a delay the first ones would be there before the last ones are asked for.
        let link: Arc<dyn Backend> = Link::new(Arc::clone(&backend), |_, _| (LATENCY, Mishap::None));
        let store = Store::over(&link);
        let behind = open(store.clone()).await.unwrap();
        for number in 3..=COUNT {
            let batch = one("t", "k", &number.to_string());
            database.commit(batch, WAIT).await.unwrap();
        }
        overwrite(backend.as_ref(), &key(35), b"junk".to_vec()).await;
        if damaged {
            let error = behind.latest().await.unwrap_err();
            assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");
            assert!(format!("{error:#}").contains(&key(35)), "{error:#}");
            assert_eq!(behind.snapshot().lsn(), 34);
            assert_eq!(read(&behind.snapshot(), "t", "k").await.unwrap(), "34");
            continue;
        }
        // Nor does one that the store turns down.
        store.next(Op::Get, &key(32), Fault::Refuse);
        let _ = backend.delete(&key(30)).await.unwrap();
        assert_eq!(behind.latest().await.unwrap().lsn(), 29);
        assert!(!store.has_faults(), "it was asked for");
        assert_eq!(read(&behind.snapshot(), "t", "k").await.unwrap(), "29");
        let error = open(Arc::clone(&backend)).await.unwrap_err();
        assert_eq!(ErrorKind::of(&error), ErrorKind::Corrupt, "{error:#}");
        assert!(format!("{error:#}").contains(&key(30)), "{error:#}");
    }
}

/// The replies come in any order.
#[tokio::test(start_paused = true)]
async fn records_that_arrive_out_of_order_are_applied_in_it() {
    let (backend, database) = with_records(2).await;
    let mut random = crate::bucket::Random::new(698, 1);
    let link = Link::new(backend, move |_, _| {
        (Duration::from_millis(random.below(200)), Mishap::None)
    });
    let behind = open(link).await.unwrap();
    for number in 3..=150_u32 {
        let batch = one("t", &(number % 7).to_string(), &number.to_string());
        database.commit(batch, WAIT).await.unwrap();
    }
    // Several calls of a handle at once, one of which gives up halfway, get in no one's way.
    let (first, second, _) = tokio::join!(
        behind.latest(),
        behind.latest(),
        tokio::time::timeout(Duration::from_millis(700), behind.latest()),
    );
    for snapshot in [first.unwrap(), second.unwrap()] {
        assert_eq!(snapshot.lsn(), 150);
        for number in 144..=150_u32 {
            let row = read(&snapshot, "t", &(number % 7).to_string()).await;
            assert_eq!(row.unwrap(), number.to_string());
        }
    }
}

/// Whoever reads ahead and then waits for something else of the store can't be what keeps it from being served.
#[tokio::test(start_paused = true)]
async fn a_store_that_takes_one_request_at_once_is_enough() {
    let (backend, database) = with_records(2).await;
    let link = Link::new(Arc::clone(&backend), |_, _| (LATENCY, Mishap::None));
    let crowd = Crowd::over(link, 1);
    let behind = open(crowd.clone()).await.unwrap();
    // Enough to look for the end as well.
    for number in 3..=100_u32 {
        let batch = one("t", "k", &number.to_string());
        database.commit(batch, WAIT).await.unwrap();
    }
    let hour = Duration::from_secs(3600);
    let latest = tokio::time::timeout(hour, behind.latest()).await.unwrap().unwrap();
    assert_eq!(latest.lsn(), 100);
    let opened = tokio::time::timeout(hour, open(crowd)).await.unwrap().unwrap();
    assert_eq!(opened.snapshot().lsn(), 100);
}

/// Each reads the record that it needs, and all of them together as many ahead as one alone.
#[tokio::test(start_paused = true)]
async fn many_calls_at_once_do_not_multiply_what_is_in_memory() {
    const CALLS: usize = 40;
    let (backend, database) = with_records(2).await;
    let link = Link::new(Arc::clone(&backend), |_, _| (LATENCY, Mishap::None));
    let crowd = Crowd::over(link, 1000);
    let behind = open(crowd.clone()).await.unwrap();
    for number in 3..=100_u32 {
        let batch = one("t", "k", &number.to_string());
        database.commit(batch, WAIT).await.unwrap();
    }
    crowd.most.store(0, Ordering::Relaxed);
    let calls = (0..CALLS).map(|_| behind.latest());
    for latest in futures::future::join_all(calls).await {
        assert_eq!(latest.unwrap().lsn(), 100);
    }
    let most = crowd.most.load(Ordering::Relaxed);
    assert!(most <= CALLS + 15, "{most}");
}
