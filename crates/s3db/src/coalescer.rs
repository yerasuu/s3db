//! Debounces repeated writes to the same key within a short window into
//! one real `put_cas` -- fewer requests at the cost of `flush_interval`'s
//! worth of artificial latency, a deliberate trade-off for a key that gets
//! written far more often than it's read.
//!
//! [`WriteCoalescer::flush`] never does a blind CAS against whatever etag
//! was current when the debounce window started: by the time it actually
//! runs, another writer (or this same coalescer's own prior flush) may
//! already have changed the key, and a stale-etag CAS would either fail
//! outright or -- worse, in a naive implementation -- get treated as "lost
//! the race, drop this write silently". Neither is acceptable for
//! something that exists purely to save requests, not to change what
//! "every write eventually lands" means. `flush` re-reads the current etag
//! and retries instead -- but retrying isn't automatically safe either: a
//! sequence number tags every pending value, so a `flush` can tell "this is
//! still the latest write" (safe to store) from "a newer `write` has happened
//! since, whose own flush should land instead" (abandon, rather than risk this
//! stale value clobbering what that newer write already applied).
//!
//! A value stays pending until storage confirms it. A flush that fails for any
//! reason leaves it there and schedules another one, so a write is only ever
//! lost with the process. Call [`WriteCoalescer::flush`] for each key before
//! exiting.
//!
//! It stores the bytes it is given, as they are: seal them first (see
//! [`crate::Cipher::seal`], with the key as AAD) or they are stored in
//! plaintext. The last write wins, over what other processes stored too: a
//! flush reads the current etag and writes over whatever is there.

use crate::backend::{Backend, Cas};
use anyhow::Result;
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

/// Base of the jittered delay added to `flush_interval` after a failed flush,
/// so an outage isn't hammered at the pace of a short debounce window.
const RETRY_BASE_BACKOFF: Duration = Duration::from_millis(100);

/// Caps that delay at 25.6 s: a value waiting to be stored exists only in this
/// process, so it can't wait long after storage is back.
const MAX_BACKOFF_ATTEMPT: u32 = 8;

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

pub struct WriteCoalescer {
    inner: Arc<dyn Backend>,
    flush_interval: Duration,
    pending: Mutex<HashMap<String, Pending>>,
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
            next_seq: AtomicU64::new(0),
        })
    }

    /// Every critical section leaves the map consistent, so one that panicked
    /// is no reason to lose the other keys' writes.
    fn pending(&self) -> MutexGuard<'_, HashMap<String, Pending>> {
        self.pending.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Records `value` as the latest pending write for `key`, replacing
    /// whatever was pending before, and -- only if no flush is already
    /// scheduled for `key` -- schedules a [`Self::flush`] after
    /// `flush_interval`. A second, third, ... call for the same `key`
    /// before that flush runs just updates the pending value in place;
    /// only the last one actually gets written.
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
    /// CAS-with-reread, up to 3 attempts: see this module's own doc
    /// comment for why a blind CAS here would be wrong.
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
