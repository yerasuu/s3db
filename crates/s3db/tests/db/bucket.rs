//! What the history checker and the death matrix run on: a bucket in memory, a witness of all that
//! reaches it, and the connection of each process, which has the mishaps of a network.
//!
//! In memory, so that with the clock paused a run has the same order of requests each time, but for
//! the waits that the engine takes at random.

use crate::log::{HEADER, Record, key as log_key, opened, undigested};
use crate::store::{Op, cipher};
use anyhow::{Result, bail};
use futures::future::BoxFuture;
use s3db::{Backend, Cas, DeleteOutcome};
use serde_bytes::ByteBuf;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::task::JoinSet;

const LOG: &str = "app/main/log/";
const CHECKPOINTS: &str = "app/main/ckpt/";

/// Numbers that only depend on the seed: splitmix64.
pub struct Random(u64);

impl Random {
    /// Its own sequence for each `line` of a run, so that what one of them does isn't changed by when
    /// the others get their turn.
    pub fn new(seed: u64, line: u64) -> Self {
        let mut random = Random(seed ^ line.wrapping_mul(0x9e37_79b9_7f4a_7c15));
        random.next();
        random
    }

    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut mixed = self.0;
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        mixed ^ (mixed >> 31)
    }

    pub fn below(&mut self, end: u64) -> u64 {
        self.next() % end
    }

    pub fn percent(&mut self, chance: u64) -> bool {
        self.below(100) < chance
    }

    pub fn pick<'a, T>(&mut self, from: &'a [T]) -> &'a T {
        &from[usize::try_from(self.below(from.len() as u64)).unwrap()]
    }
}

/// The order in which things happen, whichever process they happen to.
#[derive(Clone, Default)]
pub struct Moments(Arc<AtomicU64>);

impl Moments {
    pub fn now(&self) -> u64 {
        self.0.fetch_add(1, Ordering::SeqCst)
    }
}

/// A store that never fails.
#[derive(Default)]
pub struct Memory(Mutex<Objects>);

#[derive(Default)]
struct Objects {
    stored: BTreeMap<String, (Vec<u8>, u64)>,
    writes: u64,
}

impl std::fmt::Debug for Memory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Memory")
    }
}

#[async_trait::async_trait]
impl Backend for Memory {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    async fn hides_nested_keys(&self) -> Result<bool> {
        Ok(false)
    }

    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        let found = self.0.lock().unwrap().stored.get(key).cloned();
        Ok(found.map_or((Vec::new(), None), |(body, version)| (body, Some(version.to_string()))))
    }

    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        let mut objects = self.0.lock().unwrap();
        let version = objects.stored.get(key).map(|(_, version)| version.to_string());
        if version.as_deref() != expected_etag {
            return Ok(Cas::Conflict);
        }
        objects.writes += 1;
        let version = objects.writes;
        objects.stored.insert(key.to_string(), (body, version));
        Ok(Cas::Ok)
    }

    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        self.delete_many(&[key.to_string()]).await
    }

    async fn delete_cas(&self, key: &str, etag: &str) -> Result<Cas> {
        let mut objects = self.0.lock().unwrap();
        let version = objects.stored.get(key).map(|(_, version)| version.to_string());
        if version.as_deref() != Some(etag) {
            return Ok(Cas::Conflict);
        }
        objects.stored.remove(key);
        Ok(Cas::Ok)
    }

    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        let mut objects = self.0.lock().unwrap();
        for key in keys {
            objects.stored.remove(key);
        }
        Ok(DeleteOutcome::default())
    }

    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        let objects = self.0.lock().unwrap();
        let listed = objects.stored.range(prefix.to_string()..);
        Ok(listed
            .take_while(|(key, _)| key.starts_with(prefix))
            .map(|(key, (body, _))| (key.clone(), body.len() as u64))
            .collect())
    }

    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        let objects = self.0.lock().unwrap();
        let Some((body, _)) = objects.stored.get(key) else {
            return Err(s3db::ErrorKind::NotFound.tag(anyhow::anyhow!("{key} isn't there")));
        };
        let (from, to) = (usize::try_from(offset)?, usize::try_from(offset + len)?);
        Ok(body[from..to].to_vec())
    }
}

/// Sees everything that a bucket stores, and keeps the records that are trimmed later on. It is
/// below the connections, so what it knows doesn't depend on any answer that a process got.
pub struct Witness {
    inner: Arc<dyn Backend>,
    moments: Moments,
    seen: Mutex<Seen>,
}

#[derive(Default)]
struct Seen {
    /// By position, with the moment since which each may have been there.
    records: BTreeMap<u64, (u64, Vec<u8>)>,
    remnants: BTreeMap<u64, Vec<u8>>,
    /// What nobody may ever do. Told at the end, since the engine would take a panic for a failed
    /// request.
    crimes: Vec<String>,
}

impl std::fmt::Debug for Witness {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Witness")
    }
}

fn position(key: &str) -> Option<u64> {
    key.strip_prefix(LOG)?.replace('/', "").parse().ok()
}

impl Witness {
    pub fn over(inner: Arc<dyn Backend>, moments: &Moments) -> Arc<Self> {
        Arc::new(Witness {
            inner,
            moments: moments.clone(),
            seen: Mutex::default(),
        })
    }

    /// Every record there ever was, in order, with the moment since which it may have been there, after
    /// checking what sections 4.2, 4.3 and 8.3 of the document say of them: no position is empty,
    /// taken twice or given back.
    pub fn records(&self) -> Vec<(u64, Record)> {
        let seen = self.seen.lock().unwrap();
        assert_eq!(seen.crimes, Vec::<String>::new());
        let mut previous = vec![0; 32];
        let mut found = Vec::with_capacity(seen.records.len());
        for (lsn, (moment, stored)) in (1..).zip(seen.records.values()) {
            let key = log_key(lsn);
            let plain = opened(&key, stored);
            let record: Record = rmp_serde::from_slice(&plain).unwrap();
            assert_eq!((record.lsn, record.previous.as_slice()), (lsn, previous.as_slice()));
            previous = Sha256::digest(stored).to_vec();
            if let Some(remnant) = seen.remnants.get(&lsn) {
                #[derive(serde::Deserialize)]
                struct Remnant {
                    lsn: u64,
                    id: ByteBuf,
                    digest: ByteBuf,
                }
                let sealed = undigested(remnant).strip_prefix(HEADER).unwrap();
                let plain = cipher().open(&format!("{key}#remnant"), sealed).unwrap();
                let left: Remnant = rmp_serde::from_slice(&plain).unwrap();
                assert_eq!((left.lsn, &left.id), (lsn, &record.id), "the remnant of another record");
                assert_eq!(left.digest, previous, "the remnant of other bytes");
            }
            found.push((*moment, record));
        }
        found
    }

    pub fn trimmed(&self) -> usize {
        self.seen.lock().unwrap().remnants.len()
    }

    fn accuse(&self, crime: String) {
        self.seen.lock().unwrap().crimes.push(crime);
    }
}

#[async_trait::async_trait]
impl Backend for Witness {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    async fn hides_nested_keys(&self) -> Result<bool> {
        self.inner.hides_nested_keys().await
    }

    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.inner.get(key).await
    }

    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        let moment = self.moments.now();
        let kept = position(key).map(|lsn| (lsn, body.clone()));
        let answer = self.inner.put_cas(key, body, expected_etag).await?;
        if answer == Cas::Conflict {
            return Ok(answer);
        }
        if expected_etag.is_some() && kept.is_none() {
            self.accuse(format!("{key} was replaced"));
        }
        if let Some((lsn, body)) = kept {
            let mut seen = self.seen.lock().unwrap();
            let is_new = match (expected_etag, body.starts_with(HEADER)) {
                (None, false) => seen.records.insert(lsn, (moment, body)).is_none(),
                (Some(_), true) => seen.remnants.insert(lsn, body).is_none(),
                _ => false,
            };
            if !is_new {
                seen.crimes.push(format!("{key} was written again"));
            }
        }
        Ok(answer)
    }

    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        self.delete_many(&[key.to_string()]).await
    }

    async fn delete_cas(&self, key: &str, etag: &str) -> Result<Cas> {
        self.accuse(format!("{key} was deleted"));
        self.inner.delete_cas(key, etag).await
    }

    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        for key in keys {
            // Of a checkpoint only once there is a later one, and nothing else in this phase.
            let mut listed = self.inner.list_prefix(CHECKPOINTS).await?.into_iter();
            if !key.starts_with(CHECKPOINTS) || !listed.any(|(other, _)| other > *key) {
                self.accuse(format!("{key} was deleted"));
            }
        }
        self.inner.delete_many(keys).await
    }

    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        self.inner.list_prefix(prefix).await
    }

    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.inner.get_range(key, offset, len).await
    }
}

/// What becomes of a request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mishap {
    None,
    /// It doesn't reach the store, and the error doesn't say so.
    Lost,
    /// It is applied, and its reply is lost.
    Unanswered,
    /// The store turns it down for good.
    Refused,
    /// A proxy sends it twice, and the reply is the second one. Of a write only.
    Twice,
    /// The sender gives up on it, and a write is applied after this long.
    Late(Duration),
    /// The same, but not until [`Link::release`].
    Held,
}

/// Decides on each request, by its number in the connection, from 1.
type Plan = Box<dyn FnMut(usize, Op) -> (Duration, Mishap) + Send>;

/// The connection of one process to the bucket.
pub struct Link {
    inner: Arc<dyn Backend>,
    state: Mutex<State>,
}

struct State {
    plan: Plan,
    requests: usize,
    held: Vec<BoxFuture<'static, ()>>,
    late: JoinSet<()>,
}

impl std::fmt::Debug for Link {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Link")
    }
}

impl Link {
    /// `plan` gives how long each request takes to get to the store, and what becomes of it.
    pub fn new(
        inner: Arc<dyn Backend>,
        plan: impl FnMut(usize, Op) -> (Duration, Mishap) + Send + 'static,
    ) -> Arc<Self> {
        Arc::new(Link {
            inner,
            state: Mutex::new(State {
                plan: Box::new(plan),
                requests: 0,
                held: Vec::new(),
                late: JoinSet::new(),
            }),
        })
    }

    pub fn requests(&self) -> usize {
        self.state.lock().unwrap().requests
    }

    /// Whatever is asked for from now on has this end.
    pub fn becomes(&self, mishap: Mishap) {
        self.state.lock().unwrap().plan = Box::new(move |_, _| (Duration::ZERO, mishap));
    }

    /// The writes that were held arrive, the last one first, as nothing keeps their order.
    pub async fn release(&self) {
        let held = std::mem::take(&mut self.state.lock().unwrap().held);
        for write in held.into_iter().rev() {
            write.await;
        }
    }

    /// Returns once every late write has arrived.
    pub async fn land_all(&self) {
        let late = std::mem::take(&mut self.state.lock().unwrap().late);
        late.join_all().await;
    }

    async fn run<T, F>(&self, op: Op, request: impl Fn(Arc<dyn Backend>) -> F) -> Result<T>
    where
        T: Send + 'static,
        F: Future<Output = Result<T>> + Send + 'static,
    {
        let (delay, mishap) = {
            let mut state = self.state.lock().unwrap();
            state.requests += 1;
            let number = state.requests;
            (state.plan)(number, op)
        };
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
        let is_write = matches!(op, Op::Put | Op::Delete);
        let send = || request(Arc::clone(&self.inner));
        match mishap {
            Mishap::Twice if is_write => {
                send().await?;
                send().await
            }
            Mishap::None | Mishap::Twice => send().await,
            Mishap::Refused => Err(s3db::backend::permanent(anyhow::anyhow!("injected refusal"))),
            Mishap::Unanswered => {
                send().await?;
                bail!("injected lost reply")
            }
            Mishap::Late(after) if is_write => {
                let write = send();
                self.state.lock().unwrap().late.spawn(async move {
                    tokio::time::sleep(after).await;
                    write.await.unwrap();
                });
                bail!("injected delay")
            }
            Mishap::Held if is_write => {
                let write = send();
                let write = Box::pin(async move {
                    write.await.unwrap();
                });
                self.state.lock().unwrap().held.push(write);
                bail!("injected delay")
            }
            Mishap::Lost | Mishap::Late(_) | Mishap::Held => bail!("injected failure"),
        }
    }
}

#[async_trait::async_trait]
impl Backend for Link {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    async fn hides_nested_keys(&self) -> Result<bool> {
        self.inner.hides_nested_keys().await
    }

    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.run(Op::Get, |inner| {
            let key = key.to_string();
            async move { inner.get(&key).await }
        })
        .await
    }

    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        self.run(Op::Put, |inner| {
            let (key, body, etag) = (key.to_string(), body.clone(), expected_etag.map(str::to_string));
            async move { inner.put_cas(&key, body, etag.as_deref()).await }
        })
        .await
    }

    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        self.delete_many(&[key.to_string()]).await
    }

    async fn delete_cas(&self, key: &str, etag: &str) -> Result<Cas> {
        self.run(Op::Delete, |inner| {
            let (key, etag) = (key.to_string(), etag.to_string());
            async move { inner.delete_cas(&key, &etag).await }
        })
        .await
    }

    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        self.run(Op::Delete, |inner| {
            let keys = keys.to_vec();
            async move { inner.delete_many(&keys).await }
        })
        .await
    }

    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        self.run(Op::List, |inner| {
            let prefix = prefix.to_string();
            async move { inner.list_prefix(&prefix).await }
        })
        .await
    }

    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.run(Op::Range, |inner| {
            let key = key.to_string();
            async move { inner.get_range(&key, offset, len).await }
        })
        .await
    }
}
