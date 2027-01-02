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
use crate::doubt::put_for_sure;
use crate::error::ErrorKind;
use crate::pulse::{self, Pulse, Watched};
use anyhow::Result;
use std::collections::HashMap;
use std::future::poll_fn;
use std::pin::pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Poll, Waker};
use std::time::Duration;
use tokio::sync::{Notify, oneshot};

type Caller = oneshot::Sender<Result<Cas>>;

/// The [`WriteCoalescer::write_confirmed`] calls that one `put_cas` will answer.
struct Batch {
    /// Of the last of them.
    value: Vec<u8>,
    waiting: Vec<Caller>,
}

fn answer(callers: Vec<Caller>, outcome: &Result<Cas>) {
    for caller in callers {
        let outcome = match outcome {
            Ok(cas) => Ok(*cas),
            // An error can't be cloned, and each caller has to get its own.
            Err(error) => Err(ErrorKind::of(error).tag(anyhow::anyhow!("{error:#}"))),
        };
        // One that is no longer waiting was cancelled.
        let _ = caller.send(outcome);
    }
}

/// The confirmed writes of one key.
#[derive(Default)]
struct Writes {
    /// What the next `put_cas` will carry.
    next: Option<Batch>,
    /// Those that the one under way will answer. Here and not with its task, which may stop
    /// for good with them: an error tells them more than nothing.
    storing: Vec<Caller>,
    /// The task that stores them, a single one for each key, or two of them would conflict with
    /// one another. `None` if it is for one of the callers to start it.
    task: Option<Arc<Pulse>>,
}

impl Writes {
    fn are_of(&self, task: &Arc<Pulse>) -> bool {
        self.task.as_ref().is_some_and(|current| Arc::ptr_eq(current, task))
    }
}

/// A task that stores the writes of a key. Dropped before that is done, because its
/// runtime is shutting down or the backend panicked, it takes the key away: its callers then
/// get an error, and the next write starts another task instead of waiting for that one for good.
struct Storing {
    coalescer: Arc<WriteCoalescer>,
    key: String,
    task: Arc<Pulse>,
}

impl Drop for Storing {
    fn drop(&mut self) {
        let mut unanswered = self.coalescer.unanswered.lock();
        let of_key = unanswered.by_key.get(&self.key);
        let is_current = of_key.is_some_and(|writes| writes.are_of(&self.task));
        let left = if is_current {
            unanswered.by_key.remove(&self.key)
        } else {
            None
        };
        drop(unanswered);
        // Only now, as it wakes the callers.
        drop(left);
    }
}

/// The writes that aren't answered yet. Apart from the store, which must not stay open for whoever looks after these.
#[derive(Default)]
struct Unanswered {
    writes: Mutex<AllWrites>,
    /// Told when a task was found that nobody goes on with.
    stopped: Notify,
}

#[derive(Default)]
struct AllWrites {
    by_key: HashMap<String, Writes>,
    is_watched: bool,
}

impl Unanswered {
    /// Every critical section leaves the map consistent, so one that panicked
    /// is no reason to fail the other keys' writes.
    fn lock(&self) -> MutexGuard<'_, AllWrites> {
        self.writes.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

pub struct WriteCoalescer {
    inner: Arc<dyn Backend>,
    flush_interval: Duration,
    unanswered: Arc<Unanswered>,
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
            unanswered: Arc::default(),
        })
    }

    /// Stores `value` at `key` and returns once that is settled, after `flush_interval`
    /// and the requests it takes: a read and a `put_cas` for all the calls for `key`
    /// within that time. Only the last value is stored, and that answers the calls
    /// before it as well, as if theirs had been stored and replaced at once.
    ///
    /// [`Cas::Conflict`] if somebody else wrote to `key` meanwhile. Theirs stays and
    /// nothing was stored: read it and decide again. [`crate::ErrorKind::Unconfirmed`] if that can't be told, as an
    /// attempt got no answer and may have been stored before theirs.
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
    /// only the reply lost, but nothing writes it afterwards. The same goes for a call that is cancelled, except that its value may
    /// still be on its way.
    pub async fn write_confirmed(self: &Arc<Self>, key: String, value: Vec<u8>) -> Result<Cas> {
        let (caller, mut answered) = oneshot::channel();
        {
            let mut unanswered = self.unanswered.lock();
            let next = &mut unanswered.by_key.entry(key.clone()).or_default().next;
            let batch = next.get_or_insert_with(|| Batch {
                value: Vec::new(),
                waiting: Vec::new(),
            });
            batch.value = value;
            batch.waiting.push(caller);
        }
        loop {
            let mut stopped = pin!(self.unanswered.stopped.notified());
            // Before looking, or a task that stops in between would go unnoticed.
            stopped.as_mut().enable();
            self.start(&key);
            tokio::select! {
                biased;
                outcome = &mut answered => return match outcome {
                    Ok(outcome) => outcome,
                    Err(_) => crate::error::fail!(
                        Unconfirmed,
                        "coalescer: the task storing {key} ended early, so the write may not have been stored"
                    ),
                },
                () = stopped => {}
            }
        }
    }

    /// Starts a task to store the writes of `key`, if there are some that have none.
    fn start(self: &Arc<Self>, key: &str) {
        let task = Pulse::new();
        {
            let mut unanswered = self.unanswered.lock();
            match unanswered.by_key.get_mut(key) {
                Some(writes) if writes.task.is_none() => writes.task = Some(Arc::clone(&task)),
                _ => return,
            }
            // Whoever waits for it may be in another runtime than the task, which goes on only for as
            // long as its own is driven.
            if !unanswered.is_watched {
                unanswered.is_watched = pulse::watch(self.unanswered.clone());
            }
        }
        let storing = Storing {
            coalescer: Arc::clone(self),
            key: key.to_string(),
            task,
        };
        // A task of its own, so that a caller that is cancelled doesn't take with it
        // the writes of the others.
        tokio::spawn(async move { storing.run().await });
    }
}

impl Storing {
    async fn run(&self) {
        let mut store = pin!(self.store());
        let current = poll_fn(|context| {
            // Its runtime may be driven again after another task has taken its place. Going on would
            // store what its callers were told isn't stored any more.
            match self.coalescer.unanswered.lock().by_key.get(&self.key) {
                Some(writes) if writes.are_of(&self.task) => {}
                _ => return Poll::Ready(()),
            }
            store.as_mut().poll(context)
        });
        self.task.follow(current).await;
    }

    /// Stores the confirmed writes of the key, batch after batch, until there are none.
    async fn store(&self) {
        let WriteCoalescer {
            inner,
            flush_interval,
            unanswered,
        } = &*self.coalescer;
        loop {
            // Before the wait, so that whatever others store during it is a conflict. Not
            // from a cache, whose etag may already be an old one.
            let current = inner.get_uncached(&self.key).await;
            if current.is_ok() {
                tokio::time::sleep(*flush_interval).await;
            }
            let value = unanswered.lock().by_key.get_mut(&self.key).and_then(|writes| {
                let batch = writes.next.take()?;
                writes.storing = batch.waiting;
                Some(batch.value)
            });
            let outcome = match (current, value) {
                // Bytes that weren't sealed may be equal to somebody else's. No caller said which version it expected, so
                // the key having them is all that was asked for.
                (Ok((_, etag)), Some(value)) => put_for_sure(inner.as_ref(), &self.key, value, etag.as_deref()).await,
                (Err(error), _) => Err(error),
                (Ok(_), None) => return,
            };
            let mut unanswered = unanswered.lock();
            let Some(of_key) = unanswered.by_key.get_mut(&self.key) else {
                return;
            };
            let callers = std::mem::take(&mut of_key.storing);
            let is_done = of_key.next.is_none();
            if is_done {
                unanswered.by_key.remove(&self.key);
            }
            drop(unanswered);
            answer(callers, &outcome);
            if is_done {
                return;
            }
        }
    }
}

impl Watched for Unanswered {
    fn look(&self) -> bool {
        let (mut wakers, mut unknown) = (Vec::new(), Vec::new());
        let mut has_stopped = false;
        let mut all = self.lock();
        all.by_key.retain(|_, writes| {
            if !writes.task.as_ref().is_some_and(|task| task.has_stopped(&mut wakers)) {
                return true;
            }
            has_stopped = true;
            writes.task = None;
            // Whether that was stored isn't known, and its value is with the task.
            unknown.append(&mut writes.storing);
            // The others are for one of the callers to go on with, in its own runtime.
            let batch = writes.next.as_ref();
            batch.is_some_and(|batch| batch.waiting.iter().any(|caller| !caller.is_closed()))
        });
        all.is_watched = all.by_key.values().any(|writes| writes.task.is_some());
        let is_watched = all.is_watched;
        drop(all);
        // With nothing locked, as all of these wake somebody.
        drop(unknown);
        wakers.into_iter().for_each(Waker::wake);
        if has_stopped {
            self.stopped.notify_waiters();
        }
        is_watched
    }
}
