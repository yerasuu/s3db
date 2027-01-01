//! What a commit with an object of its own leaves behind in a runtime that nobody drives any more: uploads that
//! ended, and others that were being polled.

use super::commit::{WAIT, read};
use super::idle_runtimes::runtime;
use super::large::large;
use super::open::{create, open_with};
use anyhow::Result;
use s3db::db::{Database, Options};
use s3db::{Backend, Cas, DeleteOutcome, ListPage};
use std::future::poll_fn;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::task::Poll;
use std::time::Duration;

/// A store that does something else with the first object of a commit.
#[derive(Debug)]
struct First {
    inner: Arc<dyn Backend>,
    /// The uploads that began.
    uploads: AtomicUsize,
    /// Those that got through.
    stored: AtomicUsize,
    how: How,
}

#[derive(Debug)]
enum How {
    /// It never ends.
    Stays,
    /// It is polled a second time for as long as the test wants.
    Polled(Polled),
}

#[derive(Debug)]
struct Polled {
    began: Mutex<Option<mpsc::Sender<()>>>,
    end: Mutex<mpsc::Receiver<()>>,
    has_ended: AtomicBool,
    is_dropped: Arc<AtomicBool>,
}

struct Told(Arc<AtomicBool>);

impl Drop for Told {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

impl First {
    async fn first(&self) {
        let Polled {
            began,
            end,
            has_ended,
            is_dropped,
        } = match &self.how {
            How::Stays => return std::future::pending().await,
            How::Polled(polled) => polled,
        };
        let _told = Told(Arc::clone(is_dropped));
        tokio::task::yield_now().await;
        poll_fn(|_| {
            began.lock().unwrap().take().unwrap().send(()).unwrap();
            end.lock().unwrap().recv().unwrap();
            has_ended.store(true, Ordering::SeqCst);
            Poll::<()>::Pending
        })
        .await;
    }
}

#[async_trait::async_trait]
impl Backend for First {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.inner.get(key).await
    }

    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        let is_upload = key.contains("/sst/");
        if is_upload && self.uploads.fetch_add(1, Ordering::SeqCst) == 0 {
            self.first().await;
        }
        let ended = self.inner.put_cas(key, body, expected_etag).await;
        self.stored.fetch_add(usize::from(is_upload), Ordering::SeqCst);
        ended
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

    async fn list_page(&self, prefix: &str, after: Option<&str>, limit: usize) -> Result<ListPage> {
        self.inner.list_page(prefix, after, limit).await
    }

    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.inner.get_range(key, offset, len).await
    }
}

async fn with_first(root: &Path, how: How) -> (Arc<First>, Database) {
    let inner = super::store::redb(root);
    create(Arc::clone(&inner))
        .await
        .unwrap()
        .create_table("t", WAIT)
        .await
        .unwrap();
    let store = Arc::new(First {
        inner,
        uploads: AtomicUsize::new(0),
        stored: AtomicUsize::new(0),
        how,
    });
    let options = Options::default().with_batch_wait(Duration::ZERO);
    let database = open_with(Arc::clone(&store) as Arc<dyn Backend>, options)
        .await
        .unwrap();
    (store, database)
}

/// Another runtime goes on with the commits of one that stopped, and only stores again what wasn't stored.
#[test]
fn an_object_that_was_stored_is_not_stored_again_by_another_runtime() {
    let dir = tempfile::tempdir().unwrap();
    let (stopped, other) = (runtime(), runtime());
    let (store, database) = other.block_on(with_first(dir.path(), How::Stays));
    let mut calls = ["held", "stored", "too"].map(|key| {
        let database = database.clone();
        Box::pin(async move { database.commit(large(key, "1"), WAIT).await })
    });
    stopped.block_on(async {
        for call in &mut calls {
            assert!(futures::poll!(call.as_mut()).is_pending());
        }
        while store.stored.load(Ordering::SeqCst) < 2 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        // For the tasks to end too.
        tokio::time::sleep(Duration::from_millis(50)).await;
    });
    other.block_on(async {
        let mut before = None;
        for call in calls {
            let version = call.await.unwrap();
            assert!(before < Some(version));
            before = Some(version);
        }
        assert_eq!(store.uploads.load(Ordering::SeqCst), 4, "only the first one again");
        for key in ["held", "stored", "too"] {
            assert_eq!(read(&database.snapshot(), "t", key).await.unwrap(), "1");
        }
    });
}

/// It has a permit of the handle, and maybe one of the store.
#[test]
fn an_upload_that_is_dropped_while_it_is_polled_goes_with_that_poll() {
    let dir = tempfile::tempdir().unwrap();
    let (stopped, other) = (runtime(), runtime());
    let (began, has_begun) = mpsc::channel();
    let (end, ends) = mpsc::channel();
    let is_dropped = Arc::new(AtomicBool::new(false));
    let how = How::Polled(Polled {
        began: Mutex::new(Some(began)),
        end: Mutex::new(ends),
        has_ended: AtomicBool::new(false),
        is_dropped: Arc::clone(&is_dropped),
    });
    let (store, database) = other.block_on(with_first(dir.path(), how));
    let mut call = Box::pin({
        let database = database.clone();
        async move { database.commit(large("a", "1"), WAIT).await }
    });
    stopped.block_on(async { assert!(futures::poll!(call.as_mut()).is_pending()) });
    let leaving = std::thread::spawn(move || {
        has_begun.recv().unwrap();
        drop(call);
        end.send(()).unwrap();
    });
    stopped.block_on(poll_fn(|context| {
        let How::Polled(polled) = &store.how else {
            unreachable!()
        };
        if polled.has_ended.load(Ordering::SeqCst) {
            return Poll::Ready(());
        }
        context.waker().wake_by_ref();
        Poll::Pending
    }));
    assert!(
        is_dropped.load(Ordering::SeqCst),
        "it stays while nobody drives the runtime"
    );
    leaving.join().unwrap();
    other.block_on(database.commit(large("b", "2"), WAIT)).unwrap();
    drop(stopped);
}
