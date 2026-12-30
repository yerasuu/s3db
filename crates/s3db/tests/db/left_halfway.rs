//! What a commit with an object of its own leaves behind in a runtime that nobody drives any more.

use crate::commit::{WAIT, read};
use crate::idle_runtimes::runtime;
use crate::large::large;
use crate::open::{create, open_with};
use anyhow::Result;
use s3db::db::{Database, Options};
use s3db::{Backend, Cas, DeleteOutcome, ListPage};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

/// A store where the first object of a commit never gets.
#[derive(Debug)]
struct First {
    inner: Arc<dyn Backend>,
    /// The uploads that began.
    uploads: AtomicUsize,
    /// Those that got through.
    stored: AtomicUsize,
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
            return std::future::pending().await;
        }
        let ended = self.inner.put_cas(key, body, expected_etag).await;
        self.stored.fetch_add(usize::from(is_upload), Ordering::SeqCst);
        ended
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

    async fn list_page(&self, prefix: &str, after: Option<&str>, limit: usize) -> Result<ListPage> {
        self.inner.list_page(prefix, after, limit).await
    }

    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.inner.get_range(key, offset, len).await
    }
}

async fn with_first(root: &Path) -> (Arc<First>, Database) {
    let inner = crate::store::redb(root);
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
    let (store, database) = other.block_on(with_first(dir.path()));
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
