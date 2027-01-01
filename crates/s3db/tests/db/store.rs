//! A store whose requests fail when they are told to, or all of them from one on.

use super::LocalBackend;
use anyhow::{Result, bail};
use futures::StreamExt;
use futures::future::BoxFuture;
use s3db::cipher::SALT_LEN;
use s3db::{Backend, Cas, Cipher, DeleteOutcome, ListPage, LocalEngine, LocalParams};
use std::path::Path;
use std::sync::{Arc, LazyLock, Mutex};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Op {
    Get,
    /// Of part of an object.
    Range,
    Put,
    /// Of a prefix, given as the key.
    List,
    /// Of one or several objects, given by the first one.
    Delete,
}

pub enum Fault {
    /// Nothing reaches the store, and the error doesn't say so: a dropped connection, a
    /// `409`, a `429` or a `503`.
    Fail,
    /// The store turns it down for good, as with a revoked credential.
    Refuse,
    /// The request is applied and its reply is lost.
    LandThenFail,
    /// Something else than what was sent is stored, and the reply is lost. Of a write only.
    AlterThenFail(fn(&mut Vec<u8>)),
    /// The request is applied twice, and the reply is the second one: a proxy that repeats it.
    /// Of a write only.
    Twice,
    /// Nobody knows of the request until [`Store::land_late`] applies it. Of a write only.
    Strand,
    /// Runs first, then the request goes through: another process in between.
    After(BoxFuture<'static, ()>),
    /// The same, and then this happens to the request.
    Then(BoxFuture<'static, ()>, Box<Fault>),
    /// The request goes through, and its reply comes once this has run.
    ReplyAfter(BoxFuture<'static, ()>),
    /// Nothing is applied and the reply is a conflict: S3 answers so to a request that overlaps
    /// with another one for the same key. Of a write only.
    Conflict,
}

/// What happens to the requests of a process that dies, or whose store does.
#[derive(Debug, Clone, Copy)]
pub enum Dying {
    Before,
    /// They are applied, and nobody is there for the reply.
    After,
    /// The store turns them down, as with a revoked credential.
    Refused,
}

#[derive(Default)]
struct State {
    faults: Vec<(Op, String, Fault)>,
    requests: usize,
    dies: Option<(usize, Dying)>,
    stranded: Option<(String, Vec<u8>, Option<String>)>,
    meanwhile: Option<(usize, BoxFuture<'static, ()>)>,
}

pub struct Store {
    inner: Arc<dyn Backend>,
    state: Mutex<State>,
}

impl std::fmt::Debug for Store {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Store")
    }
}

pub fn redb(root: &Path) -> Arc<dyn Backend> {
    let params = LocalParams::new(root.to_string_lossy().into_owned(), LocalEngine::Redb);
    Arc::new(LocalBackend::new(&params))
}

pub fn cipher() -> Arc<Cipher> {
    // Once: deriving a key takes long on purpose, and a test opens hundreds of objects.
    static CIPHER: LazyLock<Arc<Cipher>> =
        LazyLock::new(|| Arc::new(Cipher::derive("test passphrase", &[7; SALT_LEN]).unwrap()));
    Arc::clone(&CIPHER)
}

pub async fn put(backend: &dyn Backend, key: &str, body: &[u8]) {
    assert_eq!(
        backend.put_cas(key, body.to_vec(), None).await.unwrap(),
        Cas::Ok,
        "{key}"
    );
}

/// A page of listing and one key more, of empty objects whose keys start with `start`.
pub async fn put_a_page_of_keys(backend: &dyn Backend, start: &str) {
    // A few at a time: each one under way may hold a connection, with a descriptor at each end of it.
    futures::stream::iter(0..1001)
        .for_each_concurrent(32, |number| async move {
            put(backend, &format!("{start}-{number}"), b"").await
        })
        .await;
}

/// The name that `--exact` takes for the `peer_process` of the module at `path`, wherever these modules are mounted.
pub fn peer_of(path: &str) -> String {
    let (_, within) = path.split_once("::").unwrap();
    format!("{within}::peer_process")
}

/// Every object of the store, with its etag.
pub async fn objects(backend: &dyn Backend) -> Vec<(String, Vec<u8>, Option<String>)> {
    let mut found = Vec::new();
    for (key, _) in backend.list_prefix("").await.unwrap() {
        let (body, etag) = backend.get(&key).await.unwrap();
        found.push((key, body, etag));
    }
    found
}

impl Store {
    pub fn over(inner: &Arc<dyn Backend>) -> Arc<Self> {
        Arc::new(Store {
            inner: Arc::clone(inner),
            state: Mutex::default(),
        })
    }

    /// Applies `fault` to the next `op` on `key`, once.
    pub fn next(&self, op: Op, key: &str, fault: Fault) {
        self.state.lock().unwrap().faults.push((op, key.to_string(), fault));
    }

    /// From the request number `first` on, the first one being 1, all of them fail.
    pub fn die_at(&self, first: usize, dying: Dying) {
        self.state.lock().unwrap().dies = Some((first, dying));
    }

    /// All of them fail from now on.
    pub fn go_down(&self, how: Dying) {
        self.die_at(0, how);
    }

    /// Runs `other` right before the request number `number` goes through, whatever it is.
    pub fn before_request(&self, number: usize, other: impl Future<Output = ()> + Send + 'static) {
        self.state.lock().unwrap().meanwhile = Some((number, Box::pin(other)));
    }

    pub fn come_back(&self) {
        self.state.lock().unwrap().dies = None;
    }

    pub fn requests(&self) -> usize {
        self.state.lock().unwrap().requests
    }

    /// `false` once every fault given to [`Self::next`] has been hit.
    pub fn has_faults(&self) -> bool {
        !self.state.lock().unwrap().faults.is_empty()
    }

    /// Applies the write that [`Fault::Strand`] held back.
    pub async fn land_late(&self) -> Cas {
        let (key, body, etag) = self.state.lock().unwrap().stranded.take().unwrap();
        self.inner.put_cas(&key, body, etag.as_deref()).await.unwrap()
    }

    fn hit(&self, op: Op, key: &str) -> Option<Fault> {
        let mut state = self.state.lock().unwrap();
        state.requests += 1;
        let number = state.requests;
        if let Some((_, other)) = state.meanwhile.take_if(|(at, _)| *at == number) {
            return Some(Fault::After(other));
        }
        let hit = state.faults.iter().position(|(on, at, _)| *on == op && at == key);
        match state.dies {
            Some((first, Dying::Before)) if state.requests >= first => Some(Fault::Fail),
            Some((first, Dying::After)) if state.requests >= first => Some(Fault::LandThenFail),
            Some((first, Dying::Refused)) if state.requests >= first => Some(Fault::Refuse),
            _ => hit.map(|index| state.faults.remove(index).2),
        }
    }

    async fn run<T>(&self, op: Op, key: &str, request: impl Future<Output = Result<T>> + Send) -> Result<T> {
        let fault = Self::reached(self.hit(op, key)).await;
        Self::apply(fault, op, key, request).await
    }

    async fn reached(fault: Option<Fault>) -> Option<Fault> {
        let Some(Fault::Then(other, fault)) = fault else {
            return fault;
        };
        other.await;
        Some(*fault)
    }

    async fn apply<T>(
        fault: Option<Fault>,
        op: Op,
        key: &str,
        request: impl Future<Output = Result<T>> + Send,
    ) -> Result<T> {
        match fault {
            None => request.await,
            Some(Fault::Fail) => bail!("injected {op:?} failure on {key}"),
            Some(Fault::Refuse) => Err(s3db::backend::permanent(anyhow::anyhow!("injected refusal of {key}"))),
            Some(Fault::LandThenFail) => {
                request.await?;
                bail!("injected lost reply to {op:?} on {key}")
            }
            Some(Fault::After(other)) => {
                other.await;
                request.await
            }
            Some(Fault::ReplyAfter(other)) => {
                let reply = request.await;
                other.await;
                reply
            }
            Some(Fault::AlterThenFail(_) | Fault::Twice | Fault::Strand | Fault::Conflict | Fault::Then(..)) => {
                panic!("not for {op:?}")
            }
        }
    }
}

#[async_trait::async_trait]
impl Backend for Store {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    async fn hides_nested_keys(&self) -> Result<bool> {
        self.inner.hides_nested_keys().await
    }

    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.run(Op::Get, key, self.inner.get(key)).await
    }

    async fn put_cas(&self, key: &str, mut body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        match Self::reached(self.hit(Op::Put, key)).await {
            Some(Fault::AlterThenFail(alter)) => {
                alter(&mut body);
                let _ = self.inner.put_cas(key, body, expected_etag).await?;
                bail!("injected altered write to {key}")
            }
            Some(Fault::Strand) => {
                self.state.lock().unwrap().stranded = Some((key.to_string(), body, expected_etag.map(str::to_string)));
                bail!("injected write on its way to {key}")
            }
            Some(Fault::Conflict) => Ok(Cas::Conflict),
            Some(Fault::Twice) => {
                let _ = self.inner.put_cas(key, body.clone(), expected_etag).await?;
                self.inner.put_cas(key, body, expected_etag).await
            }
            fault => Self::apply(fault, Op::Put, key, self.inner.put_cas(key, body, expected_etag)).await,
        }
    }

    async fn list_page(&self, prefix: &str, after: Option<&str>, limit: usize) -> Result<ListPage> {
        self.run(Op::List, prefix, self.inner.list_page(prefix, after, limit))
            .await
    }

    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        self.run(Op::List, prefix, self.inner.list_prefix(prefix)).await
    }

    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        self.run(Op::Delete, key, self.inner.delete(key)).await
    }

    async fn delete_cas(&self, key: &str, etag: &str) -> Result<Cas> {
        self.run(Op::Delete, key, self.inner.delete_cas(key, etag)).await
    }

    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        let first = keys.first().map_or("", String::as_str);
        self.run(Op::Delete, first, self.inner.delete_many(keys)).await
    }

    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.run(Op::Range, key, self.inner.get_range(key, offset, len)).await
    }
}
