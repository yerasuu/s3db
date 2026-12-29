//! An in-memory store with counters for etags, whose requests a test can hold or cut off.

use anyhow::{Result, bail};
use s3db::{Backend, Cas, DeleteOutcome, SpooledBackend};
use std::collections::BTreeMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::Semaphore;

#[derive(Debug, Default)]
struct Objects {
    stored: BTreeMap<String, (u64, Vec<u8>)>,
    last: u64,
}

/// Which request waits, and whether the store has done it by then.
#[derive(Debug)]
struct Hold {
    /// How many requests to let through first.
    after: usize,
    /// Only those that write a key with this ending count.
    written: Option<&'static str>,
    has_landed: bool,
}

#[derive(Debug)]
pub struct Store {
    objects: Mutex<Objects>,
    pub down: AtomicBool,
    hold: Mutex<Option<Hold>>,
    arrived: Semaphore,
    let_go: Semaphore,
}

impl Default for Store {
    fn default() -> Self {
        Store {
            objects: Mutex::default(),
            down: AtomicBool::new(false),
            hold: Mutex::default(),
            arrived: Semaphore::new(0),
            let_go: Semaphore::new(0),
        }
    }
}

impl Store {
    /// The request that comes after `after` more waits, once it is done or before it is.
    pub fn hold_nth(&self, after: usize, has_landed: bool) {
        *self.hold.lock().unwrap() = Some(Hold {
            after,
            written: None,
            has_landed,
        });
    }

    /// The next write of a key with this ending waits, once it is done or before it is.
    pub fn hold_write(&self, ending: &'static str, has_landed: bool) {
        *self.hold.lock().unwrap() = Some(Hold {
            after: 0,
            written: Some(ending),
            has_landed,
        });
    }

    /// Has `process` deliver a write that it has queued for a key with this ending. It lands,
    /// and nobody hears.
    pub async fn deliver_unheard(&self, process: &SpooledBackend, ending: &'static str) {
        self.hold_write(ending, true);
        let cut_off = async {
            self.wait_held().await;
            self.down.store(true, Ordering::SeqCst);
            self.let_go();
        };
        let (report, ()) = tokio::join!(process.recover_pending(), cut_off);
        assert_eq!(report.unwrap().still_pending, 1);
        self.down.store(false, Ordering::SeqCst);
    }

    pub async fn wait_held(&self) {
        self.arrived.acquire().await.unwrap().forget();
    }

    pub fn let_go(&self) {
        self.let_go.add_permits(1);
    }

    /// Does `request`, held if its turn has come.
    async fn answer<T>(&self, key: &str, is_write: bool, request: impl FnOnce(&mut Objects) -> T) -> Result<T> {
        let held = {
            let mut hold = self.hold.lock().unwrap();
            let counts = |hold: &mut Hold| match hold.written {
                Some(ending) => is_write && key.ends_with(ending),
                None => true,
            };
            hold.take_if(|hold| {
                let is_its_turn = counts(hold) && hold.after == 0;
                hold.after = hold.after.saturating_sub(1);
                is_its_turn
            })
        };
        let mut request = Some(request);
        let mut done = None;
        if held.as_ref().is_some_and(|hold| hold.has_landed) {
            done = request.take().map(|request| request(&mut self.objects.lock().unwrap()));
        }
        if held.is_some() {
            self.arrived.add_permits(1);
            self.let_go.acquire().await.unwrap().forget();
        }
        if self.down.load(Ordering::SeqCst) {
            bail!("no answer for {key}");
        }
        Ok(match (done, request) {
            (Some(done), _) => done,
            (None, Some(request)) => request(&mut self.objects.lock().unwrap()),
            (None, None) => unreachable!(),
        })
    }
}

fn etag_of(objects: &Objects, key: &str) -> Option<String> {
    objects.stored.get(key).map(|(etag, _)| etag.to_string())
}

#[async_trait::async_trait]
impl Backend for Store {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        let found = self
            .answer(key, false, |objects| objects.stored.get(key).cloned())
            .await?;
        Ok(found.map_or((Vec::new(), None), |(etag, body)| (body, Some(etag.to_string()))))
    }

    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        let put = |objects: &mut Objects| {
            if etag_of(objects, key).as_deref() != expected_etag {
                return Cas::Conflict;
            }
            objects.last += 1;
            let etag = objects.last;
            objects.stored.insert(key.to_string(), (etag, body));
            Cas::Ok
        };
        self.answer(key, true, put).await
    }

    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        self.delete_many(&[key.to_string()]).await
    }

    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        let delete = |objects: &mut Objects| objects.stored.retain(|key, _| !keys.contains(key));
        self.answer("a delete", true, delete).await?;
        Ok(DeleteOutcome::new(keys.len(), keys.len()))
    }

    async fn delete_cas(&self, key: &str, expected_etag: &str) -> Result<Cas> {
        let delete = |objects: &mut Objects| {
            if etag_of(objects, key).as_deref() != Some(expected_etag) {
                return Cas::Conflict;
            }
            objects.stored.remove(key);
            Cas::Ok
        };
        self.answer(key, true, delete).await
    }

    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        let list = |objects: &mut Objects| {
            let listed = objects.stored.iter().filter(|(key, _)| key.starts_with(prefix));
            listed
                .map(|(key, (_, body))| (key.clone(), body.len() as u64))
                .collect()
        };
        self.answer(prefix, false, list).await
    }

    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        let (body, _) = self.get(key).await?;
        let (start, end) = (offset as usize, (offset + len) as usize);
        Ok(body[start..end].to_vec())
    }
}
