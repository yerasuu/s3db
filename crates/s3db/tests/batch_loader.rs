//! `BatchLoader` bounds the tasks it spawns, not only the fetches in flight.
#![allow(deprecated)]

use anyhow::Result;
use s3db::cipher::SALT_LEN;
use s3db::payload::MAX_OBJECT_BYTES;
use s3db::{Backend, BatchLoader, Cas, Cipher, DeleteOutcome, MemoryBudget};
use std::sync::Arc;
use tokio::sync::Semaphore;

/// Holds every `get` until the test opens the gate.
#[derive(Debug)]
struct Gated {
    gate: Semaphore,
}

#[async_trait::async_trait]
impl Backend for Gated {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    async fn get(&self, _key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.gate.acquire().await?.forget();
        Ok((Vec::new(), None))
    }

    async fn put_cas(&self, _key: &str, _body: Vec<u8>, _expected_etag: Option<&str>) -> Result<Cas> {
        anyhow::bail!("read-only")
    }

    async fn delete(&self, _key: &str) -> Result<DeleteOutcome> {
        anyhow::bail!("read-only")
    }

    async fn delete_cas(&self, _key: &str, _etag: &str) -> Result<Cas> {
        anyhow::bail!("read-only")
    }

    async fn delete_many(&self, _keys: &[String]) -> Result<DeleteOutcome> {
        anyhow::bail!("read-only")
    }

    async fn list_prefix(&self, _prefix: &str) -> Result<Vec<(String, u64)>> {
        anyhow::bail!("read-only")
    }

    async fn get_range(&self, _key: &str, _offset: u64, _len: u64) -> Result<Vec<u8>> {
        anyhow::bail!("read-only")
    }

    #[cfg(feature = "streaming")]
    async fn put_stream(&self, _key: &str, _source: &std::path::Path) -> Result<()> {
        anyhow::bail!("read-only")
    }

    #[cfg(feature = "streaming")]
    async fn get_stream(&self, _key: &str, _dest: &std::path::Path) -> Result<()> {
        anyhow::bail!("read-only")
    }
}

#[tokio::test]
async fn load_many_spawns_no_more_tasks_than_the_budget_allows() {
    const KEYS: usize = 50;
    let gated = Arc::new(Gated {
        gate: Semaphore::new(0),
    });
    let backend: Arc<dyn Backend> = gated.clone();
    let cipher = Arc::new(Cipher::derive("test passphrase", &[5u8; SALT_LEN]).unwrap());
    let loader = BatchLoader::new(MemoryBudget::new(3 * MAX_OBJECT_BYTES));

    let load = tokio::spawn({
        let backend = backend.clone();
        async move {
            loader
                .load_many::<u32>(&backend, &cipher, (0..KEYS).map(|i| format!("{i}.json")))
                .await
        }
    });
    for _ in 0..10 {
        tokio::task::yield_now().await;
    }
    // Every spawned fetch holds its own handle on the backend, besides
    // `gated`, `backend` and the loading task's clone.
    let held_by_tasks = Arc::strong_count(&gated) - 3;
    assert!(held_by_tasks <= 3, "{held_by_tasks} fetch tasks alive at once");

    gated.gate.add_permits(KEYS);
    assert_eq!(load.await.unwrap().len(), KEYS);
}
