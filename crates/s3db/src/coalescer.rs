//! Joins repeated writes to the same key within a short window into one real
//! `put_cas` -- fewer requests at the cost of `flush_interval`'s worth of added
//! latency, for a key that gets written far more often than it's read.
//!
//! [`WriteCoalescer::write_confirmed`] is the one to use for anything that matters. It
//! returns once the store has the value, or a newer one written here after it, and
//! otherwise says that it hasn't. It never writes over what another process stored
//! since: that is a [`Cas::Conflict`].
//!
//! [`WriteCoalescer::write`] returns before anything is stored, and **what it was given
//! is lost if the process dies before the flush**, with nobody told. It is also the last
//! one to win over what other processes stored: a flush reads the current etag and
//! writes over whatever is there, however much newer. It is only for values that can be
//! lost.
//!
//! What [`WriteCoalescer::write`] left pending stays so until storage confirms it. A
//! flush that fails for any reason leaves it there and schedules another one. Call
//! [`WriteCoalescer::flush_all`] before exiting.
//!
//! Both store the bytes they are given, as they are: seal them first (see
//! [`crate::Cipher::seal`], with the key as AAD) or they are stored in plaintext.

use crate::backend::{Backend, Cas};
use crate::error::ErrorKind;
use crate::spool::without_replay;
use anyhow::Result;
use futures::StreamExt;
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;
use tokio::sync::oneshot;

/// Base of the jittered delay added to `flush_interval` after a failed flush,
/// so an outage isn't hammered at the pace of a short debounce window.
const RETRY_BASE_BACKOFF: Duration = Duration::from_millis(100);

/// Caps that delay at 25.6 s: a value waiting to be stored exists only in this
/// process, so it can't wait long after storage is back.
const MAX_BACKOFF_ATTEMPT: u32 = 8;

/// Keys [`WriteCoalescer::flush_all`] stores at once.
const CONCURRENT_FLUSHES: usize = 16;

/// How often [`WriteCoalescer::flush_all`] starts over on a key that keeps getting newer
/// values.
const MAX_SUPERSEDED: usize = 8;

/// One [`WriteCoalescer::write`] not yet known to be stored.
struct Write {
    seq: u64,
    value: Vec<u8>,
    /// Tells a flush whose write is no longer pending whether another flush
    /// stored this same write or a newer one replaced it.
    landed: AtomicBool,
}

struct Pending {
    write: Arc<Write>,
    /// Whether a spawned task has yet to start flushing this key. A write
    /// arriving once that task is running can't count on it.
    scheduled: bool,
    failures: u32,
}

/// The [`WriteCoalescer::write_confirmed`] calls that one `put_cas` will answer.
struct Batch {
    /// Of the last of them.
    value: Vec<u8>,
    waiting: Vec<oneshot::Sender<Result<Cas>>>,
}

impl Batch {
    fn answer(self, outcome: &Result<Cas>) {
        for caller in self.waiting {
            let outcome = match outcome {
                Ok(cas) => Ok(*cas),
                // An error can't be cloned, and each caller has to get its own.
                Err(error) => Err(ErrorKind::of(error).tag(anyhow::anyhow!("{error:#}"))),
            };
            // One that is no longer waiting was cancelled.
            let _ = caller.send(outcome);
        }
    }
}

/// Takes the key away from a task that ends without having done so itself, because its
/// runtime is shutting down or the backend panicked. Its callers then get an error, and
/// the next write starts another task instead of waiting for that one for good.
struct Confirming<'a> {
    coalescer: &'a WriteCoalescer,
    key: &'a str,
    done: bool,
}

impl Drop for Confirming<'_> {
    fn drop(&mut self) {
        if !self.done {
            self.coalescer.confirming().remove(self.key);
        }
    }
}

pub struct WriteCoalescer {
    inner: Arc<dyn Backend>,
    flush_interval: Duration,
    pending: Mutex<HashMap<String, Pending>>,
    /// The keys that a task is storing confirmed writes of, with those that its next
    /// `put_cas` will carry. A single task for each key, or two of them would conflict
    /// with one another.
    confirming: Mutex<HashMap<String, Option<Batch>>>,
    next_seq: AtomicU64,
}

impl std::fmt::Debug for WriteCoalescer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WriteCoalescer")
            .field("inner", &self.inner)
            .field("flush_interval", &self.flush_interval)
            .finish()
    }
}

impl WriteCoalescer {
    /// Wrapped in `Arc` at construction, not just at the call site: [`Self::write`]
    /// needs to hand a clone of itself to a spawned flush task, which
    /// requires `Arc<Self>` already in hand rather than the caller
    /// remembering to wrap it correctly later.
    pub fn new(inner: Arc<dyn Backend>, flush_interval: Duration) -> Arc<Self> {
        Arc::new(WriteCoalescer {
            inner,
            flush_interval,
            pending: Mutex::new(HashMap::new()),
            confirming: Mutex::new(HashMap::new()),
            next_seq: AtomicU64::new(0),
        })
    }

    /// Every critical section leaves the map consistent, so one that panicked
    /// is no reason to lose the other keys' writes.
    fn pending(&self) -> MutexGuard<'_, HashMap<String, Pending>> {
        self.pending.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// As [`Self::pending`].
    fn confirming(&self) -> MutexGuard<'_, HashMap<String, Option<Batch>>> {
        self.confirming.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Stores `value` at `key` and returns once that is settled, after `flush_interval`
    /// and the requests it takes: a read and a `put_cas` for all the calls for `key`
    /// within that time. Only the last value is stored, and that answers the calls
    /// before it as well, as if theirs had been stored and replaced at once.
    ///
    /// [`Cas::Conflict`] if somebody else wrote to `key` meanwhile. Theirs stays and
    /// nothing was stored: read it and decide again.
    ///
    /// What [`Self::write`] left pending for `key` is stored first, so that it doesn't
    /// land on top of this later.
    ///
    /// ```
    /// use s3db::{Backend, Cas, Cipher, CompressionStrategy, WriteCoalescer};
    /// use std::sync::Arc;
    ///
    /// async fn save(coalescer: &Arc<WriteCoalescer>, cipher: &Cipher, body: &[u8]) -> anyhow::Result<bool> {
    ///     let key = "counters/c.bin";
    ///     let sealed = cipher.seal(key, body, CompressionStrategy::None)?;
    ///     Ok(coalescer.write_confirmed(key.to_string(), sealed).await? == Cas::Ok)
    /// }
    /// ```
    ///
    /// # Errors
    ///
    /// When a request fails. If it was the `put_cas`, the value may have been stored and
    /// only the reply lost, but nothing here nor a [`crate::SpooledBackend`] writes it
    /// afterwards. The same goes for a call that is cancelled, except that its value may
    /// still be on its way.
    pub async fn write_confirmed(self: &Arc<Self>, key: String, value: Vec<u8>) -> Result<Cas> {
        let _ = self.flush(&key).await?;
        let (answer, answered) = oneshot::channel();
        let is_running = {
            let mut confirming = self.confirming();
            let is_running = confirming.contains_key(&key);
            let batch = confirming.entry(key.clone()).or_default().get_or_insert_with(|| Batch {
                value: Vec::new(),
                waiting: Vec::new(),
            });
            batch.value = value;
            batch.waiting.push(answer);
            is_running
        };
        if !is_running {
            let this = Arc::clone(self);
            let key = key.clone();
            // A task of its own, so that a caller that is cancelled doesn't take with it
            // the writes of the others.
            tokio::spawn(async move { this.confirm(&key).await });
        }
        match answered.await {
            Ok(outcome) => outcome,
            Err(_) => crate::error::fail!(
                Unconfirmed,
                "coalescer: the task storing {key} ended early, so the write may not have been stored"
            ),
        }
    }

    /// Stores the confirmed writes of `key`, batch after batch, until there are none.
    async fn confirm(&self, key: &str) {
        let mut confirming = Confirming {
            coalescer: self,
            key,
            done: false,
        };
        loop {
            // Before the wait, so that whatever others store during it is a conflict. Not
            // from a cache, whose etag may already be an old one.
            let current = self.inner.get_uncached(key).await;
            if current.is_ok() {
                tokio::time::sleep(self.flush_interval).await;
            }
            let batch = self.confirming().get_mut(key).and_then(Option::take);
            if let Some(mut batch) = batch {
                let outcome = match current {
                    Ok((_, etag)) => {
                        let value = std::mem::take(&mut batch.value);
                        // The caller is about to be told that it failed, so it can't land later.
                        without_replay(self.inner.put_cas(key, value, etag.as_deref())).await
                    }
                    Err(error) => Err(error),
                };
                batch.answer(&outcome);
            }
            let mut keys = self.confirming();
            if keys.get(key).is_none_or(Option::is_none) {
                keys.remove(key);
                confirming.done = true;
                return;
            }
        }
    }

    /// Stores everything [`Self::write`] has left pending, for a process about to exit.
    /// `Ok` once each of those values, or a newer one, is stored.
    ///
    /// # Errors
    ///
    /// The first failure, once every key has been tried. What failed is still pending,
    /// as with [`Self::flush`]: **it is lost if the process exits now**.
    pub async fn flush_all(self: &Arc<Self>) -> Result<()> {
        let keys: Vec<String> = self.pending().keys().cloned().collect();
        let mut flushes =
            futures::stream::iter(keys.into_iter().map(|key| async move { self.flush_latest(&key).await }))
                .buffer_unordered(CONCURRENT_FLUSHES);
        let mut first_failure = None;
        while let Some(flushed) = flushes.next().await {
            if let Err(error) = flushed {
                first_failure.get_or_insert(error);
            }
        }
        first_failure.map_or(Ok(()), Err)
    }

    /// [`Self::flush`] that goes on with the newer value if it meets one.
    async fn flush_latest(self: &Arc<Self>, key: &str) -> Result<()> {
        for _ in 0..MAX_SUPERSEDED {
            if self.flush(key).await? == Cas::Ok {
                return Ok(());
            }
        }
        crate::error::fail!(
            Conflict,
            "coalescer: {key} kept getting newer values while it was being flushed"
        )
    }

    /// Records `value` as the latest pending write for `key`, replacing
    /// whatever was pending before, and -- only if no flush is already
    /// scheduled for `key` -- schedules a [`Self::flush`] after
    /// `flush_interval`. A second, third, ... call for the same `key`
    /// before that flush runs just updates the pending value in place;
    /// only the last one actually gets written.
    ///
    /// **Nothing is stored when this returns**, and nobody is told if it never is: see
    /// this module's doc.
    #[deprecated(
        since = "0.8.0",
        note = "it returns before the value is stored, and loses it if the process dies: use `write_confirmed`"
    )]
    pub fn write(self: &Arc<Self>, key: String, value: Vec<u8>) {
        {
            let mut pending = self.pending();
            // Numbered under the lock: otherwise two racing writes could be
            // stored in the opposite order to their numbers.
            let write = Arc::new(Write {
                seq: self.next_seq.fetch_add(1, Ordering::Relaxed),
                value,
                landed: AtomicBool::new(false),
            });
            match pending.get_mut(&key) {
                Some(entry) => entry.write = write,
                None => {
                    let entry = Pending {
                        write,
                        scheduled: false,
                        failures: 0,
                    };
                    pending.insert(key.clone(), entry);
                }
            }
        }
        self.schedule(&key);
    }

    /// Spawns a delayed flush of `key`, unless nothing is pending for it or one
    /// is already on its way.
    fn schedule(self: &Arc<Self>, key: &str) {
        let delay = {
            let mut pending = self.pending();
            let Some(entry) = pending.get_mut(key).filter(|entry| !entry.scheduled) else {
                return;
            };
            entry.scheduled = true;
            match entry.failures {
                0 => self.flush_interval,
                failures => self
                    .flush_interval
                    .saturating_add(crate::resilience::full_jitter_backoff(
                        RETRY_BASE_BACKOFF,
                        failures.min(MAX_BACKOFF_ATTEMPT),
                    )),
            }
        };
        let this = Arc::clone(self);
        let key = key.to_string();
        tokio::spawn(async move {
            tokio::time::sleep(delay).await;
            if let Some(entry) = this.pending().get_mut(&key) {
                entry.scheduled = false;
            }
            if let Err(e) = this.flush(&key).await {
                tracing::warn!(target: "s3db::coalescer", key = %crate::redact::key(&key), cause = %crate::redact::cause(e.as_ref()), "flush failed, retry scheduled");
            }
        });
    }

    /// Applies whatever's currently pending for `key`, if anything --
    /// `Ok(Cas::Ok)` as a no-op if nothing is pending (already stored by a
    /// prior flush, or `key` was never written through this coalescer).
    /// [`Cas::Conflict`] means a newer [`Self::write`] replaced the value
    /// this call was storing, and that write's own flush is what lands.
    /// CAS-with-reread, up to 3 attempts.
    ///
    /// # Errors
    ///
    /// When a request fails, or those 3 attempts all lose. The value is still
    /// pending and another flush is scheduled, so the caller has nothing to
    /// write again.
    pub fn flush<'a>(self: &'a Arc<Self>, key: &'a str) -> Pin<Box<dyn Future<Output = Result<Cas>> + Send + 'a>> {
        Box::pin(async move {
            let Some(write) = self.pending().get(key).map(|entry| Arc::clone(&entry.write)) else {
                return Ok(Cas::Ok);
            };
            let result = self.store(key, &write).await;
            if result.is_err() {
                if let Some(entry) = self.pending().get_mut(key) {
                    entry.failures = entry.failures.saturating_add(1);
                }
                self.schedule(key);
            }
            result
        })
    }

    /// Never a blind CAS against the etag of when the window started: another writer, or
    /// an earlier flush, may have changed the key since, and these writes aren't dropped
    /// for losing a race. It reads the etag again instead. That alone could store an old
    /// value over a newer one, which is what the sequence numbers are for.
    async fn store(&self, key: &str, write: &Write) -> Result<Cas> {
        for _ in 0..3 {
            let (_, etag) = self.inner.get(key).await?;
            // Checked after the read, never before: a newer write not here yet
            // can't have been stored before `etag` was read, so if it is stored
            // first the put below conflicts instead of overwriting it.
            if !self.is_pending(key, write) {
                return Ok(if write.landed.load(Ordering::Acquire) {
                    Cas::Ok
                } else {
                    Cas::Conflict
                });
            }
            if self.inner.put_cas(key, write.value.clone(), etag.as_deref()).await? == Cas::Ok {
                write.landed.store(true, Ordering::Release);
                let mut pending = self.pending();
                if let Some(entry) = pending.get_mut(key) {
                    if entry.write.seq == write.seq {
                        pending.remove(key);
                    } else {
                        entry.failures = 0;
                    }
                }
                return Ok(Cas::Ok);
            }
        }
        crate::error::fail!(
            Conflict,
            "coalescer: too many CAS conflicts flushing {key} (giving up after 3 attempts, retry scheduled)"
        )
    }

    fn is_pending(&self, key: &str, write: &Write) -> bool {
        self.pending()
            .get(key)
            .is_some_and(|entry| entry.write.seq == write.seq)
    }
}
