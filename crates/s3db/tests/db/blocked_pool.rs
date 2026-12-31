//! Callers that take up all the threads that a runtime has for what blocks, waiting there for a database.

use crate::checkpoint::{has_all, put_row, with_checkpoint};
use crate::commit::{WAIT, read, with_table};
use crate::log::{append, create_table};
use crate::open::open;
use crate::sst::{blocks, named};
use anyhow::Result;
use s3db::db::{Batch, Database};
use s3db::{Backend, Cas, DeleteOutcome, ListPage};
use std::sync::{Arc, Barrier, mpsc};
use std::time::{Duration, Instant};
use tokio::runtime::{Builder, Handle, Runtime};
use tokio::sync::OnceCell;

/// A store whose requests need no such thread of the runtime that asks, as over the network.
#[derive(Debug)]
struct Elsewhere {
    inner: Arc<dyn Backend>,
    runtime: Handle,
}

impl Elsewhere {
    async fn run<T: Send + 'static>(
        &self,
        request: impl AsyncFnOnce(Arc<dyn Backend>) -> Result<T, anyhow::Error> + Send + 'static,
    ) -> Result<T> {
        let (inner, runtime) = (Arc::clone(&self.inner), self.runtime.clone());
        let (sender, reply) = tokio::sync::oneshot::channel();
        // Any thread will do but those of the runtimes.
        std::thread::spawn(move || sender.send(runtime.block_on(request(inner))));
        reply.await?
    }
}

#[async_trait::async_trait]
impl Backend for Elsewhere {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        let key = key.to_string();
        self.run(async move |inner| inner.get(&key).await).await
    }

    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        let (key, etag) = (key.to_string(), expected_etag.map(str::to_string));
        self.run(async move |inner| inner.put_cas(&key, body, etag.as_deref()).await)
            .await
    }

    async fn list_page(&self, prefix: &str, after: Option<&str>, limit: usize) -> Result<ListPage> {
        let (prefix, after) = (prefix.to_string(), after.map(str::to_string));
        self.run(async move |inner| inner.list_page(&prefix, after.as_deref(), limit).await)
            .await
    }

    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        let prefix = prefix.to_string();
        self.run(async move |inner| inner.list_prefix(&prefix).await).await
    }

    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        let key = key.to_string();
        self.run(async move |inner| inner.delete(&key).await).await
    }

    async fn delete_cas(&self, key: &str, etag: &str) -> Result<Cas> {
        let (key, etag) = (key.to_string(), etag.to_string());
        self.run(async move |inner| inner.delete_cas(&key, &etag).await).await
    }

    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        let keys = keys.to_vec();
        self.run(async move |inner| inner.delete_many(&keys).await).await
    }

    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        let key = key.to_string();
        self.run(async move |inner| inner.get_range(&key, offset, len).await)
            .await
    }
}

/// What `call` returns with every thread for what blocks waiting for it or for one like it, `callers` of them.
/// It is given the number of its caller.
fn with_all_threads_taken<T, F>(own: &Runtime, inner: Arc<dyn Backend>, callers: usize, call: F) -> Vec<T>
where
    T: Send + 'static,
    F: AsyncFn(Database, usize) -> T + Clone + Send + 'static,
{
    let backend: Arc<dyn Backend> = Arc::new(Elsewhere {
        inner,
        runtime: own.handle().clone(),
    });
    let full = Builder::new_multi_thread()
        .worker_threads(1)
        .max_blocking_threads(callers)
        .enable_all()
        .build()
        .unwrap();
    let (sender, ended) = mpsc::channel();
    // None starts before all the threads are taken.
    let all = Arc::new(Barrier::new(callers));
    let database = Arc::new(OnceCell::new());
    for caller in 0..callers {
        let (handle, sender, all, call) = (full.handle().clone(), sender.clone(), Arc::clone(&all), call.clone());
        let (backend, database) = (Arc::clone(&backend), Arc::clone(&database));
        full.spawn_blocking(move || {
            all.wait();
            let result = handle.block_on(async {
                let database: &Database = database.get_or_init(async || open(backend).await.unwrap()).await;
                call(database.clone(), caller).await
            });
            sender.send(result)
        });
    }
    drop(sender);
    let deadline = Instant::now() + Duration::from_secs(20);
    let results: Vec<T> = (0..callers)
        .map_while(|_| {
            ended
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                .ok()
        })
        .collect();
    // Or it would wait for the callers, who may be there for good.
    full.shutdown_background();
    assert_eq!(results.len(), callers, "a call hangs, or panicked");
    results
}

fn runtime() -> Runtime {
    Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap()
}

/// Too large for its rows to go in the record.
fn large(caller: usize) -> Batch {
    let mut batch = Batch::new();
    for row in 0..100 {
        batch.put("t", format!("{caller}-{row}"), format!("{caller}-{row}-").repeat(500));
    }
    batch
}

async fn has_large(database: &Database, caller: usize) {
    let snapshot = database.latest().await.unwrap();
    for row in 0..100 {
        let value = read(&snapshot, "t", &format!("{caller}-{row}")).await;
        assert_eq!(value, Some(format!("{caller}-{row}-").repeat(500)), "{caller}-{row}");
    }
}

#[test]
fn a_checkpoint_is_loaded_with_no_thread_left_for_what_blocks() {
    let own = runtime();
    let (_dir, inner) = own.block_on(async {
        let (dir, inner, database) = with_checkpoint().await;
        // Of a record that has to be read together with the checkpoint.
        put_row(&database, "last", "x").await;
        database.checkpoint().await.unwrap();
        (dir, inner)
    });
    let rows = with_all_threads_taken(&own, inner, 1, async |database, _| {
        read(&database.latest().await.unwrap(), "t", "last").await
    });
    assert_eq!(rows, [Some("x".to_string())]);
}

#[test]
fn rows_are_flushed_with_no_thread_left_for_what_blocks() {
    let own = runtime();
    let (_dir, inner, _) = own.block_on(with_checkpoint());
    let flushed = with_all_threads_taken(&own, Arc::clone(&inner), 1, async |database, _| {
        database.flush(WAIT).await.unwrap()
    });
    assert_eq!(flushed, [true]);
    own.block_on(async { has_all(&open(inner).await.unwrap()).await });
}

#[test]
fn a_checkpoint_is_stored_with_no_thread_left_for_what_blocks() {
    let own = runtime();
    let (_dir, inner) = own.block_on(async {
        let (dir, inner, database) = with_checkpoint().await;
        // Otherwise it would be the one that is there.
        put_row(&database, "last", "x").await;
        (dir, inner)
    });
    let stored = with_all_threads_taken(&own, Arc::clone(&inner), 1, async |database, _| {
        database.checkpoint().await.unwrap()
    });
    assert_eq!(stored, [8]);
    own.block_on(async { has_all(&open(inner).await.unwrap()).await });
}

/// One that takes too long to seal for the thread of the caller.
#[test]
fn a_large_checkpoint_is_stored_with_no_thread_left_for_what_blocks() {
    let own = runtime();
    let name = |table| format!("table-{table}");
    let (_dir, inner) = own.block_on(async {
        let (dir, inner, _) = with_checkpoint().await;
        let tables = (0..3000).map(|table| create_table(&name(table)));
        append(inner.as_ref(), Vec::new(), tables.collect()).await;
        (dir, inner)
    });
    let stored = with_all_threads_taken(&own, Arc::clone(&inner), 1, async |database, _| {
        database.checkpoint().await.unwrap()
    });
    assert_eq!(stored, [8]);
    own.block_on(async {
        let database = open(inner).await.unwrap();
        has_all(&database).await;
        for table in [0, 2999] {
            assert_eq!(database.snapshot().get(&name(table), "none").await.unwrap(), None);
        }
    });
}

#[test]
fn large_batches_are_stored_with_no_thread_left_for_what_blocks() {
    let own = runtime();
    let (_dir, inner, _) = own.block_on(with_table());
    with_all_threads_taken(&own, Arc::clone(&inner), 4, async |database, caller| {
        database.commit(large(caller), WAIT).await.unwrap();
        database.flush(WAIT).await.unwrap();
        database.checkpoint().await.unwrap();
        has_large(&database, caller).await;
    });
    own.block_on(async {
        let database = open(inner).await.unwrap();
        for caller in 0..4 {
            has_large(&database, caller).await;
        }
    });
}

/// Those of a batch and those of a flush, with a footer that takes too long to seal for the thread of the caller.
#[test]
fn large_footers_are_sealed_with_no_thread_left_for_what_blocks() {
    const ROWS: usize = 400;
    // Two of them don't fit in a block, and the footer has the first key and the last one of each.
    let value = "x".repeat(33_000);
    let key = |row: usize| format!("{row:01024}");
    let own = runtime();
    let (_dir, inner, _) = own.block_on(with_table());
    let mut batch = Batch::new();
    for row in 0..ROWS {
        batch.put("t", key(row), value.as_str());
    }
    let flushed = with_all_threads_taken(&own, Arc::clone(&inner), 1, async move |database, _| {
        database.commit(batch.clone(), WAIT).await.unwrap();
        database.flush(WAIT).await.unwrap()
    });
    assert_eq!(flushed, [true]);
    own.block_on(async {
        let [sst] = named(inner.as_ref()).await.try_into().unwrap();
        // It also checks the footer.
        assert_eq!(blocks(inner.as_ref(), &sst).await.len(), ROWS);
        let snapshot = open(inner).await.unwrap().snapshot();
        for row in (0..ROWS).step_by(7) {
            assert!(read(&snapshot, "t", &key(row)).await.as_ref() == Some(&value), "{row}");
        }
    });
}
