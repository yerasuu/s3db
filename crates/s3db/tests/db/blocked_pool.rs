//! Callers that take up all the threads that a runtime has for what blocks, waiting there for a database.

use crate::checkpoint::{put_row, with_checkpoint};
use crate::commit::read;
use crate::open::open;
use anyhow::Result;
use s3db::{Backend, Cas, DeleteOutcome, ListPage};
use std::sync::{Arc, mpsc};
use std::time::Duration;
use tokio::runtime::{Builder, Handle};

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

#[test]
fn a_checkpoint_is_loaded_with_no_thread_left_for_what_blocks() {
    let own = Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let (_dir, inner) = own.block_on(async {
        let (dir, inner, database) = with_checkpoint().await;
        // Of a record that has to be read together with the checkpoint.
        put_row(&database, "last", "x").await;
        database.checkpoint().await.unwrap();
        (dir, inner)
    });
    let backend: Arc<dyn Backend> = Arc::new(Elsewhere {
        inner,
        runtime: own.handle().clone(),
    });
    let full = Builder::new_multi_thread()
        .worker_threads(1)
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let (sender, opened) = mpsc::channel();
    let handle = full.handle().clone();
    full.spawn_blocking(move || {
        let row = handle.block_on(async {
            let database = open(backend).await.unwrap();
            read(&database.latest().await.unwrap(), "t", "last").await
        });
        sender.send(row)
    });
    let row = opened.recv_timeout(Duration::from_secs(20));
    // Or it would wait for the caller, who may be there for good.
    full.shutdown_background();
    assert_eq!(row.expect("it hangs").unwrap(), "x");
}
