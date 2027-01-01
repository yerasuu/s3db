//! A local backend whose next request on a chosen key misbehaves.

use super::LocalBackend;
use anyhow::{Result, bail};
use futures::future::BoxFuture;
use s3db::cipher::SALT_LEN;
use s3db::{Backend, Cas, Cipher, DeleteOutcome, ErrorKind, LocalEngine, LocalParams};
use std::path::Path;
use std::sync::{Arc, Mutex};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Op {
    Get,
    Put,
    /// Fails the way drivers do: an outcome that confirms nothing.
    Delete,
    DeleteCas,
    /// Of a prefix, given as the key.
    List,
}

pub enum Fault {
    /// Nothing reaches the storage.
    Fail,
    /// As [`Fault::Fail`], and says that the object is there and can't be given.
    Corrupt,
    /// The request is applied and its reply is lost, as an S3 timeout does.
    LandThenFail,
    /// The request is applied and answered with a conflict, as by a client that
    /// sent it twice by itself.
    LandThenConflict,
    /// Runs first, then the request goes through: another writer in between.
    After(BoxFuture<'static, ()>),
}

/// What becomes of the reply to a request that was applied.
enum Reply {
    Kept,
    Lost,
    Conflict,
}

impl Reply {
    fn pass(self, cas: Cas, key: &str) -> Result<Cas> {
        match self {
            Reply::Kept => Ok(cas),
            Reply::Lost => bail!("injected lost reply on {key}"),
            Reply::Conflict => Ok(Cas::Conflict),
        }
    }
}

pub struct Faulty {
    inner: Arc<LocalBackend>,
    faults: Mutex<Vec<(Op, String, Fault)>>,
}

impl std::fmt::Debug for Faulty {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Faulty")
    }
}

impl Faulty {
    pub fn new(root: &Path) -> (Arc<Self>, Arc<Cipher>) {
        let cipher = Cipher::derive("test passphrase", &[29u8; SALT_LEN]).unwrap();
        (Self::open(root), Arc::new(cipher))
    }

    /// The bucket that [`Self::new`] left at `root`, or a copy of it.
    pub fn open(root: &Path) -> Arc<Self> {
        let inner = LocalBackend::new(&LocalParams::new(
            root.to_string_lossy().into_owned(),
            LocalEngine::Redb,
        ));
        Arc::new(Faulty {
            inner: Arc::new(inner),
            faults: Mutex::new(Vec::new()),
        })
    }

    /// Another process on the same storage, with faults of its own.
    pub fn sibling(&self) -> Arc<Self> {
        Arc::new(Faulty {
            inner: self.inner.clone(),
            faults: Mutex::new(Vec::new()),
        })
    }

    /// Applies `fault` to the next `op` on `key`, once. A `key` ending in `*` is
    /// any that starts with the rest.
    pub fn next(&self, op: Op, key: &str, fault: Fault) {
        self.faults.lock().unwrap().push((op, key.to_string(), fault));
    }

    /// `false` once every injected fault has been hit.
    pub fn has_faults(&self) -> bool {
        !self.faults.lock().unwrap().is_empty()
    }

    async fn before(&self, op: Op, key: &str) -> Result<Reply> {
        let fault = {
            let mut faults = self.faults.lock().unwrap();
            let hit = faults.iter().position(|(on, at, _)| {
                let is_key = at.strip_suffix('*').map_or(at == key, |start| key.starts_with(start));
                *on == op && is_key
            });
            hit.map(|index| faults.remove(index).2)
        };
        match fault {
            None => Ok(Reply::Kept),
            Some(Fault::Fail) => bail!("injected {op:?} failure on {key}"),
            Some(Fault::Corrupt) => {
                let error = anyhow::anyhow!("injected damage on {key}");
                Err(ErrorKind::Corrupt.tag(error))
            }
            Some(Fault::LandThenFail) => Ok(Reply::Lost),
            Some(Fault::LandThenConflict) => Ok(Reply::Conflict),
            Some(Fault::After(other)) => {
                other.await;
                Ok(Reply::Kept)
            }
        }
    }
}

#[async_trait::async_trait]
impl Backend for Faulty {
    // As a decorator has to: the provided body would write objects of its own to find out,
    // which these tests would count as writes of the operation.
    async fn hides_nested_keys(&self) -> Result<bool> {
        self.inner.hides_nested_keys().await
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.before(Op::Get, key).await?;
        self.inner.get(key).await
    }

    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        let reply = self.before(Op::Put, key).await?;
        let cas = self.inner.put_cas(key, body, expected_etag).await?;
        reply.pass(cas, key)
    }

    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        if self.before(Op::Delete, key).await.is_err() {
            return Ok(DeleteOutcome::new(1, 0));
        }
        self.inner.delete(key).await
    }

    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        self.inner.delete_many(keys).await
    }

    async fn delete_cas(&self, key: &str, expected_etag: &str) -> Result<Cas> {
        let reply = self.before(Op::DeleteCas, key).await?;
        let cas = self.inner.delete_cas(key, expected_etag).await?;
        reply.pass(cas, key)
    }

    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        self.before(Op::List, prefix).await?;
        self.inner.list_prefix(prefix).await
    }

    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.inner.get_range(key, offset, len).await
    }

    #[cfg(feature = "streaming")]
    async fn put_stream(&self, key: &str, source: &Path) -> Result<()> {
        self.inner.put_stream(key, source).await
    }

    #[cfg(feature = "streaming")]
    async fn get_stream(&self, key: &str, dest: &Path) -> Result<()> {
        self.inner.get_stream(key, dest).await
    }
}

/// A store that has no conditional delete and says so, as only a backend from outside the crate does to its own deletes.
#[derive(Debug)]
pub struct Unconditional(pub Arc<Faulty>);

#[async_trait::async_trait]
impl Backend for Unconditional {
    async fn hides_nested_keys(&self) -> anyhow::Result<bool> {
        self.0.hides_nested_keys().await
    }
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.0.get(key).await
    }
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        self.0.put_cas(key, body, expected_etag).await
    }
    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        self.0.delete(key).await
    }
    async fn delete_cas(&self, key: &str, _: &str) -> Result<Cas> {
        Err(s3db::backend::permanent(anyhow::anyhow!(
            "{key}: this backend has no conditional delete"
        )))
    }
    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        self.0.delete_many(keys).await
    }
    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        self.0.list_prefix(prefix).await
    }
    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.0.get_range(key, offset, len).await
    }
}

/// [`Unconditional`], but for the keys that contain `marks`. Those stand for what this crate has the `r2` driver replace
/// by a marker, on condition as well, which only that driver gets to know.
#[derive(Debug)]
pub struct Marking {
    pub store: Unconditional,
    pub marks: &'static str,
}

impl Marking {
    pub fn new(faulty: &Arc<Faulty>, marks: &'static str) -> Self {
        Marking {
            store: Unconditional(Arc::clone(faulty)),
            marks,
        }
    }
}

#[async_trait::async_trait]
impl Backend for Marking {
    async fn hides_nested_keys(&self) -> anyhow::Result<bool> {
        self.store.hides_nested_keys().await
    }
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.store.get(key).await
    }
    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        self.store.put_cas(key, body, expected_etag).await
    }
    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        self.store.delete(key).await
    }
    async fn delete_cas(&self, key: &str, expected_etag: &str) -> Result<Cas> {
        if key.contains(self.marks) {
            return self.store.0.delete_cas(key, expected_etag).await;
        }
        self.store.delete_cas(key, expected_etag).await
    }
    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        self.store.delete_many(keys).await
    }
    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        self.store.list_prefix(prefix).await
    }
    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.store.get_range(key, offset, len).await
    }
}
