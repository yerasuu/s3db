//! An in-memory store whose requests a test can hold, or answer wrongly.

use anyhow::{Result, bail};
use s3db::{Backend, Cas, DeleteOutcome};
use std::collections::BTreeMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::Semaphore;

/// For a request that never comes, or is never let go: the test fails instead of hanging.
const PATIENCE: Duration = Duration::from_secs(10);

async fn take(permits: &Semaphore, what: &str) {
    let permit = tokio::time::timeout(PATIENCE, permits.acquire()).await;
    permit.unwrap_or_else(|_| panic!("{what}")).unwrap().forget();
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Op {
    Get,
    Range,
    Put,
}

/// What the answer to a write that landed says instead.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Answer {
    Lost,
    Conflict,
}

#[derive(Debug, Default)]
struct Objects {
    stored: BTreeMap<String, (u64, Vec<u8>)>,
    last: u64,
}

#[derive(Debug)]
pub struct Store {
    objects: Mutex<Objects>,
    /// The next request of this kind for a key with this ending waits.
    hold: Mutex<Option<(Op, String)>>,
    /// What the next write of a key with this ending is told.
    answer: Mutex<Option<(String, Answer)>>,
    arrived: Semaphore,
    let_go: Semaphore,
    /// Whether every third read is slow to reach the objects, so that whole flushes
    /// overtake it.
    pub uneven_reads: AtomicBool,
    reads: AtomicUsize,
    /// Whether every write fails, without landing.
    pub refuses_writes: AtomicBool,
    pub writes: AtomicUsize,
}

impl Default for Store {
    fn default() -> Self {
        Store {
            objects: Mutex::default(),
            hold: Mutex::default(),
            answer: Mutex::default(),
            arrived: Semaphore::new(0),
            let_go: Semaphore::new(0),
            uneven_reads: AtomicBool::new(false),
            reads: AtomicUsize::new(0),
            refuses_writes: AtomicBool::new(false),
            writes: AtomicUsize::new(0),
        }
    }
}

impl Store {
    pub fn hold_next(&self, op: Op, ending: &str) {
        *self.hold.lock().unwrap() = Some((op, ending.to_string()));
    }

    pub async fn wait_held(&self) {
        take(&self.arrived, "the request to hold never came").await;
    }

    pub fn let_go(&self) {
        self.let_go.add_permits(1);
    }

    pub fn answer_next(&self, ending: &str, answer: Answer) {
        *self.answer.lock().unwrap() = Some((ending.to_string(), answer));
    }

    /// Before the request takes effect, as if it were slow to arrive.
    async fn pass(&self, op: Op, key: &str) {
        if op != Op::Put
            && self.uneven_reads.load(Ordering::Relaxed)
            && self.reads.fetch_add(1, Ordering::Relaxed).is_multiple_of(3)
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let held = {
            let mut hold = self.hold.lock().unwrap();
            hold.take_if(|(held, ending)| *held == op && key.ends_with(ending.as_str()))
        };
        if held.is_some() {
            self.arrived.add_permits(1);
            take(&self.let_go, "nobody let a held request go").await;
        }
    }
}

#[async_trait::async_trait]
impl Backend for Store {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.pass(Op::Get, key).await;
        let found = self.objects.lock().unwrap().stored.get(key).cloned();
        Ok(found.map_or((Vec::new(), None), |(etag, body)| (body, Some(etag.to_string()))))
    }

    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        self.pass(Op::Put, key).await;
        self.writes.fetch_add(1, Ordering::Relaxed);
        if self.refuses_writes.load(Ordering::Relaxed) {
            bail!("the store is down");
        }
        {
            let mut objects = self.objects.lock().unwrap();
            let current = objects.stored.get(key).map(|(etag, _)| etag.to_string());
            if current.as_deref() != expected_etag {
                return Ok(Cas::Conflict);
            }
            objects.last += 1;
            let etag = objects.last;
            objects.stored.insert(key.to_string(), (etag, body));
        }
        let mut answer = self.answer.lock().unwrap();
        match answer.take_if(|(ending, _)| key.ends_with(ending.as_str())) {
            Some((_, Answer::Lost)) => bail!("connection reset"),
            Some((_, Answer::Conflict)) => Ok(Cas::Conflict),
            None => Ok(Cas::Ok),
        }
    }

    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        self.objects.lock().unwrap().stored.remove(key);
        Ok(DeleteOutcome::new(1, 1))
    }

    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        for key in keys {
            self.delete(key).await?.ensure_complete()?;
        }
        Ok(DeleteOutcome::new(keys.len(), keys.len()))
    }

    async fn delete_cas(&self, key: &str, expected_etag: &str) -> Result<Cas> {
        let mut objects = self.objects.lock().unwrap();
        if objects.stored.get(key).map(|(etag, _)| etag.to_string()).as_deref() != Some(expected_etag) {
            return Ok(Cas::Conflict);
        }
        objects.stored.remove(key);
        Ok(Cas::Ok)
    }

    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        let objects = self.objects.lock().unwrap();
        let listed = objects.stored.iter().filter(|(key, _)| key.starts_with(prefix));
        Ok(listed
            .map(|(key, (_, body))| (key.clone(), body.len() as u64))
            .collect())
    }

    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.pass(Op::Range, key).await;
        let body = self
            .objects
            .lock()
            .unwrap()
            .stored
            .get(key)
            .map(|(_, body)| body.clone());
        let range = offset as usize..(offset + len) as usize;
        match body.as_deref().and_then(|body| body.get(range)) {
            Some(part) => Ok(part.to_vec()),
            None => bail!("{key}: nothing there"),
        }
    }
}
