//! A lease the store answered `Conflict` for is only good if it is really there.

#![allow(deprecated)]

use s3db::{Backend, Cas, Cipher, DeleteOutcome, ErrorKind, LocalBackend, LocalEngine, LocalParams, ReadSnapshot};
use std::time::Duration;

/// Answers every write with a conflict, after storing it or not.
#[derive(Debug)]
struct Conflicting {
    inner: LocalBackend,
    lands: bool,
}

#[async_trait::async_trait]
impl Backend for Conflicting {
    async fn get(&self, key: &str) -> anyhow::Result<(Vec<u8>, Option<String>)> {
        self.inner.get(key).await
    }
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> anyhow::Result<Cas> {
        if self.lands {
            assert_eq!(self.inner.put_cas(key, body, expected_etag).await?, Cas::Ok);
        }
        Ok(Cas::Conflict)
    }
    async fn delete(&self, key: &str) -> anyhow::Result<DeleteOutcome> {
        self.inner.delete(key).await
    }
    async fn delete_cas(&self, key: &str, etag: &str) -> anyhow::Result<Cas> {
        self.inner.delete_cas(key, etag).await
    }
    async fn delete_many(&self, keys: &[String]) -> anyhow::Result<DeleteOutcome> {
        self.inner.delete_many(keys).await
    }
    async fn list_prefix(&self, prefix: &str) -> anyhow::Result<Vec<(String, u64)>> {
        self.inner.list_prefix(prefix).await
    }
    async fn get_range(&self, key: &str, offset: u64, len: u64) -> anyhow::Result<Vec<u8>> {
        self.inner.get_range(key, offset, len).await
    }
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

async fn open(lands: bool) -> anyhow::Result<ReadSnapshot> {
    let dir = tempfile::tempdir().unwrap();
    let inner = LocalBackend::new(&LocalParams::new(
        dir.path().to_string_lossy().to_string(),
        LocalEngine::Files,
    ));
    let cipher = Cipher::derive("snapshot conflict test", &[5u8; 16]).unwrap();
    ReadSnapshot::open(&Conflicting { inner, lands }, &cipher, Duration::from_secs(60)).await
}

#[tokio::test]
async fn a_lease_that_was_not_written_fails_the_open() {
    let error = open(false).await.err().expect("a snapshot without a lease was opened");
    assert_eq!(ErrorKind::of(&error), ErrorKind::Conflict);
}

#[tokio::test]
async fn a_conflict_from_the_write_that_landed_is_the_lease() {
    assert!(open(true).await.is_ok());
}
