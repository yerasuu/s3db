//! Calls left halfway in a runtime that nobody drives any more, as one of a single thread is once its `block_on`
//! returns. Nothing they hold may be missing for good from the calls of other runtimes.

use anyhow::{Result, bail};
use s3db::{
    Backend, Cas, CircuitBreakerConfig, DeleteOutcome, ErrorKind, ResilienceConfig, ThrottledBackend, WriteCoalescer,
};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::runtime::{Builder, Runtime};
use tokio::sync::Semaphore;
use tokio::task::JoinHandle;

/// For calls that would otherwise hang.
const PATIENCE: Duration = Duration::from_secs(20);
/// Its calls wait for [`Store::open`], or for good.
const HELD: &str = "held";

/// Keeps its objects in memory.
#[derive(Debug)]
struct Store {
    gate: Semaphore,
    is_failing: AtomicBool,
    /// Calls of [`HELD`] that got here.
    held: AtomicUsize,
    under_way: AtomicUsize,
    most_at_once: AtomicUsize,
    objects: Mutex<HashMap<String, (u64, Vec<u8>)>>,
    holds_puts: AtomicBool,
}

impl Store {
    fn new() -> Arc<Self> {
        Arc::new(Store {
            gate: Semaphore::new(0),
            is_failing: AtomicBool::new(false),
            held: AtomicUsize::new(0),
            under_way: AtomicUsize::new(0),
            most_at_once: AtomicUsize::new(0),
            objects: Mutex::default(),
            holds_puts: AtomicBool::new(false),
        })
    }

    fn open(&self) {
        self.gate.add_permits(1000);
    }

    async fn enter(&self, key: &str) -> Result<()> {
        let now = self.under_way.fetch_add(1, Ordering::SeqCst) + 1;
        self.most_at_once.fetch_max(now, Ordering::SeqCst);
        if key == HELD {
            self.held.fetch_add(1, Ordering::SeqCst);
            self.gate.acquire().await?.forget();
        }
        self.under_way.fetch_sub(1, Ordering::SeqCst);
        if self.is_failing.load(Ordering::SeqCst) {
            bail!("simulated outage");
        }
        Ok(())
    }

    fn stored(&self, key: &str) -> Vec<u8> {
        self.objects
            .lock()
            .unwrap()
            .get(key)
            .map_or(Vec::new(), |(_, body)| body.clone())
    }
}

#[async_trait::async_trait]
impl Backend for Store {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.enter(key).await?;
        let objects = self.objects.lock().unwrap();
        let found = objects.get(key);
        Ok(found.map_or((Vec::new(), None), |(version, body)| {
            (body.clone(), Some(version.to_string()))
        }))
    }
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        let held = self.holds_puts.load(Ordering::SeqCst);
        self.enter(if held { HELD } else { key }).await?;
        let mut objects = self.objects.lock().unwrap();
        let version = objects.get(key).map(|(version, _)| *version);
        if version.map(|version| version.to_string()).as_deref() != expected_etag {
            return Ok(Cas::Conflict);
        }
        objects.insert(key.to_string(), (version.unwrap_or(0) + 1, body));
        Ok(Cas::Ok)
    }
    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        self.enter(key).await?;
        Ok(DeleteOutcome::default())
    }
    async fn delete_cas(&self, key: &str, _etag: &str) -> Result<Cas> {
        self.enter(key).await?;
        Ok(Cas::Conflict)
    }
    async fn delete_many(&self, _keys: &[String]) -> Result<DeleteOutcome> {
        Ok(DeleteOutcome::default())
    }
    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        self.enter(prefix).await?;
        Ok(Vec::new())
    }
    async fn get_range(&self, _key: &str, _offset: u64, _len: u64) -> Result<Vec<u8>> {
        Ok(Vec::new())
    }
    #[cfg(feature = "streaming")]
    async fn put_stream(&self, _key: &str, _source: &std::path::Path) -> Result<()> {
        Ok(())
    }
    #[cfg(feature = "streaming")]
    async fn get_stream(&self, _key: &str, _dest: &std::path::Path) -> Result<()> {
        // Or the breaker would open, with which none goes straight there.
        Err(s3db::backend::permanent(anyhow::anyhow!("only straight to the writer")))
    }
    #[cfg(feature = "streaming")]
    async fn get_stream_to(&self, key: &str, _dest: &mut (dyn tokio::io::AsyncWrite + Send + Unpin)) -> Result<()> {
        self.enter(key).await
    }
}

const OPEN_FOR: Duration = Duration::from_millis(100);

fn throttled(store: &Arc<Store>, at_once: usize) -> Arc<ThrottledBackend> {
    let mut config = ResilienceConfig::default().with_circuit_breaker(
        CircuitBreakerConfig::default()
            .with_failure_threshold(2)
            .with_open_duration(OPEN_FOR),
    );
    config.max_concurrent_get = at_once;
    config.max_concurrent_put = at_once;
    config.max_concurrent_list = at_once;
    Arc::new(ThrottledBackend::new(store.clone(), &config))
}

fn single() -> Runtime {
    Builder::new_current_thread().enable_all().build().unwrap()
}

/// Starts `call` in `runtime` and stops driving that once the call can't go on.
#[expect(clippy::async_yields_async, reason = "it is the call that is left")]
fn leave<T: Send + 'static>(runtime: &Runtime, call: impl Future<Output = T> + Send + 'static) -> JoinHandle<T> {
    runtime.block_on(async {
        let call = tokio::spawn(call);
        for _ in 0..20 {
            tokio::task::yield_now().await;
        }
        call
    })
}

#[track_caller]
fn ends<T>(runtime: &Runtime, call: impl Future<Output = T>) -> T {
    runtime
        .block_on(async { tokio::time::timeout(PATIENCE, call).await })
        .expect("it waits for a call that nobody goes on with")
}

#[test]
fn a_permit_comes_back_from_a_runtime_that_nobody_drives() {
    let store = Store::new();
    let db = throttled(&store, 1);
    let (stopped, driven) = (single(), single());
    let left = [db.clone(), db.clone(), db.clone()];
    let [reading, deleting, listing] = left;
    let reading = leave(&stopped, async move { reading.get(HELD).await.map(drop) });
    let deleting = leave(&stopped, async move { deleting.delete(HELD).await.map(drop) });
    let listing = leave(&stopped, async move { listing.list_prefix(HELD).await.map(drop) });
    assert_eq!(store.held.load(Ordering::SeqCst), 3);

    ends(&driven, db.get("k")).unwrap();
    assert_eq!(ends(&driven, db.put_cas("k", b"v".to_vec(), None)).unwrap(), Cas::Ok);
    ends(&driven, db.list_prefix("k")).unwrap();

    // What was left halfway still ends if somebody drives its runtime again, and gives back nothing twice.
    store.open();
    for call in [reading, deleting, listing] {
        ends(&stopped, call).unwrap().unwrap();
    }
    store.most_at_once.store(0, Ordering::SeqCst);
    let reads = (0..8).map(|_| db.get("k"));
    for read in ends(&driven, futures::future::join_all(reads)) {
        read.unwrap();
    }
    assert_eq!(store.most_at_once.load(Ordering::SeqCst), 1);
}

/// They are first in line, so each permit that is let go of goes to one of them.
#[test]
fn nor_is_one_lost_on_calls_that_wait_there() {
    const LEFT: usize = 100;
    let store = Store::new();
    let db = throttled(&store, 1);
    let (stopped, driven) = (single(), single());
    let calls: Vec<_> = (0..LEFT)
        .map(|_| {
            let db = db.clone();
            leave(&stopped, async move { db.get(HELD).await.map(drop) })
        })
        .collect();
    assert_eq!(store.held.load(Ordering::SeqCst), 1);
    for _ in 0..3 {
        ends(&driven, db.get("k")).unwrap();
    }
    store.open();
    for call in calls {
        ends(&stopped, call).unwrap().unwrap();
    }
}

#[test]
fn as_many_calls_go_at_once_as_the_limit_says() {
    let store = Store::new();
    let db = throttled(&store, 2);
    let driven = single();
    ends(&driven, async {
        let calls = futures::future::join_all((0..6).map(|_| db.get(HELD)));
        let opening = async {
            tokio::time::sleep(Duration::from_millis(100)).await;
            store.open();
        };
        for call in tokio::join!(calls, opening).0 {
            call.unwrap();
        }
    });
    assert_eq!(store.most_at_once.load(Ordering::SeqCst), 2);
}

/// However long it takes: only what isn't gone on with loses its permit.
#[test]
fn a_slow_call_keeps_its_permit() {
    let store = Store::new();
    let db = throttled(&store, 1);
    let driven = single();
    ends(&driven, async {
        let slow = db.get(HELD);
        let waiting = async {
            tokio::time::sleep(Duration::from_millis(50)).await;
            db.get("k").await
        };
        let opening = async {
            tokio::time::sleep(Duration::from_secs(2)).await;
            store.open();
        };
        let (slow, waiting, ()) = tokio::join!(slow, waiting, opening);
        slow.and(waiting).unwrap();
    });
    assert_eq!(store.most_at_once.load(Ordering::SeqCst), 1);
}

/// While there is a trial under way, every other call is turned down.
#[test]
fn a_trial_left_halfway_does_not_keep_the_breaker_open() {
    let store = Store::new();
    let db = throttled(&store, 4);
    let (stopped, driven) = (single(), single());
    store.is_failing.store(true, Ordering::SeqCst);
    for _ in 0..2 {
        assert!(ends(&driven, db.get("k")).is_err());
    }
    std::thread::sleep(OPEN_FOR * 2);
    store.is_failing.store(false, Ordering::SeqCst);
    let trial = db.clone();
    let trial = leave(&stopped, async move { trial.get(HELD).await.map(drop) });
    assert_eq!(store.held.load(Ordering::SeqCst), 1);
    let error = ends(&driven, db.get("k")).unwrap_err();
    assert!(error.to_string().contains("circuit breaker open"), "{error}");
    ends(&driven, async {
        while db.get("k").await.is_err() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    });
    // Nor does it when it is dropped, long after another one closed it.
    trial.abort();
    drop(stopped);
    ends(&driven, db.get("k")).unwrap();
}

/// [`Store::get_stream`] fails, which is where a download goes that finds none free.
#[cfg(feature = "streaming")]
#[test]
fn downloads_left_halfway_do_not_keep_others_from_going_straight_to_their_writer() {
    let store = Store::new();
    let db = throttled(&store, 4);
    let (stopped, driven) = (single(), single());
    for _ in 0..2 {
        let db = db.clone();
        drop(leave(&stopped, async move {
            db.get_stream_to(HELD, &mut tokio::io::sink()).await
        }));
    }
    assert_eq!(store.held.load(Ordering::SeqCst), 2);
    let mut sink = tokio::io::sink();
    ends(&driven, async {
        while db.get_stream_to("k", &mut sink).await.is_err() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    });
}

const WINDOW: Duration = Duration::from_millis(50);

/// The task that stores the writes of a key belongs to the runtime of the first of them.
#[test]
fn a_coalesced_write_does_not_wait_for_a_runtime_that_nobody_drives() {
    let store = Store::new();
    let coalescer = WriteCoalescer::new(store.clone(), WINDOW);
    let (stopped, driven) = (single(), single());
    let first = coalescer.clone();
    let first = leave(&stopped, async move {
        first.write_confirmed("k".into(), b"1".to_vec()).await
    });
    let calls = async {
        // In the order in which they are made, of which the last one stays.
        tokio::join!(
            coalescer.write_confirmed("k".into(), b"2".to_vec()),
            coalescer.write_confirmed("k".into(), b"3".to_vec())
        )
    };
    let (second, third) = ends(&driven, calls);
    assert_eq!((second.unwrap(), third.unwrap()), (Cas::Ok, Cas::Ok));
    assert_eq!(store.stored("k"), b"3");
    // It was replaced at once, as far as its caller can tell.
    assert_eq!(ends(&stopped, first).unwrap().unwrap(), Cas::Ok);
    assert_eq!(store.stored("k"), b"3");
}

#[test]
fn a_coalesced_write_that_was_being_stored_there_is_unconfirmed() {
    let store = Store::new();
    let coalescer = WriteCoalescer::new(store.clone(), Duration::ZERO);
    let (stopped, driven) = (single(), single());
    store.holds_puts.store(true, Ordering::SeqCst);
    let first = coalescer.clone();
    let first = leave(&stopped, async move {
        first.write_confirmed("k".into(), b"1".to_vec()).await
    });
    stopped.block_on(async {
        while store.held.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    });
    store.holds_puts.store(false, Ordering::SeqCst);
    let second = ends(&driven, coalescer.write_confirmed("k".into(), b"2".to_vec()));
    assert_eq!(second.unwrap(), Cas::Ok);
    store.open();
    let error = ends(&stopped, first).unwrap().unwrap_err();
    assert_eq!(ErrorKind::of(&error), ErrorKind::Unconfirmed, "{error:#}");
    // Nor is it stored later.
    ends(&stopped, async { tokio::time::sleep(WINDOW).await });
    assert_eq!(store.stored("k"), b"2");
}
