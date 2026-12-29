//! Joins repeated writes to the same key within a short window into one real
//! `put_cas` -- fewer requests at the cost of `flush_interval`'s worth of added
//! latency, for a key that gets written far more often than it's read.
//!
//! [`WriteCoalescer::write_confirmed`] returns once the store has the value, or a newer one
//! written here after it, and otherwise says that it hasn't. It never writes over what
//! another process stored since: that is a [`Cas::Conflict`].
//!
//! It stores the bytes it is given, as they are: seal them first (see
//! [`crate::Cipher::seal`], with the key as AAD) or they are stored in plaintext.
//!
//! It takes any key as well. Where [`Backend::hides_nested_keys`], as on MinIO, one below
//! another object's (`a.json/b.json` next to `a.json`) is stored and left out of listings, so
//! backups and [`crate::key_rotation::reencrypt`] miss it.

use crate::backend::{Backend, Cas};
use crate::error::ErrorKind;
use crate::spool::without_replay;
use anyhow::Result;
use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;
use tokio::sync::oneshot;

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
    /// The keys that a task is storing confirmed writes of, with those that its next
    /// `put_cas` will carry. A single task for each key, or two of them would conflict
    /// with one another.
    confirming: Mutex<HashMap<String, Option<Batch>>>,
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
    /// Wrapped in `Arc` at construction, not just at the call site:
    /// [`Self::write_confirmed`] needs to hand a clone of itself to a spawned task, which
    /// requires `Arc<Self>` already in hand rather than the caller
    /// remembering to wrap it correctly later.
    pub fn new(inner: Arc<dyn Backend>, flush_interval: Duration) -> Arc<Self> {
        Arc::new(WriteCoalescer {
            inner,
            flush_interval,
            confirming: Mutex::new(HashMap::new()),
        })
    }

    /// Every critical section leaves the map consistent, so one that panicked
    /// is no reason to fail the other keys' writes.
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
}
