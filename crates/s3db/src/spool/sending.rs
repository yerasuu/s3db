//! Changes on their way to the store: every write and delete of a [`super::SpooledBackend`].
//!
//! A request that was sent may be applied whoever waits for its answer, and only its answer tells when that can't
//! happen any more. So one that is given up, by dropping its future, goes on to its end in a task of its own,
//! and whatever has to be held until then is: the mark that [`WriteSpool::writes_ended`] waits for, and the claims
//! of the queued writes that it sends or makes too old.
//!
//! It can't go on once its runtime is shut down, and the store may apply it all the same. That is noted, for
//! [`WriteSpool::ensure_none_cut_off`]; what was held is let go of.
//!
//! One that has no condition could then land over what was stored after its caller gave up on it, so what comes
//! next to its keys waits for it. See [`Change::waits_for`].

use super::pulse::{self, Pulse, Waiting};
use super::{Claim, Claims, WRITING, WriteSpool, random_op_id};
use crate::error::check;
use anyhow::{Context as _, Result};
use std::collections::HashMap;
use std::pin::Pin;
use std::sync::atomic::Ordering;
use std::sync::{Arc, PoisonError};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};
use tokio::runtime::Handle;

/// How much memory the changes that were given up may take before no other is begun. While the store
/// doesn't answer, a caller that gives up on each and tries again would otherwise fill it.
const MAX_GIVEN_UP_BYTES: usize = 256 * 1024 * 1024;
/// What a change takes besides its bodies and keys, by far.
const CHANGE_OVERHEAD: usize = 16 * 1024;
/// How long after its runtime was shut down a change may still be applied. S3 and R2 refuse a request 15 minutes after it
/// was signed, which was before, and one that got there in time doesn't take as long as the minute on top.
const MAY_STILL_LAND: Duration = Duration::from_secs(16 * 60);

/// What is known of a change to the store before it is sent.
pub(super) struct Change {
    pub(super) keys: Vec<String>,
    /// How many bytes of values it has in memory.
    pub(super) len: usize,
    /// Whether it only replaces or deletes the versions it names, so that landing late it can't undo a later
    /// change.
    pub(super) is_conditional: bool,
}

impl Change {
    /// Whether this one can't be sent before `late`, of the same key, has ended. Between two with a condition the
    /// store tells which came first, and whoever tries a write again must not depend on the answer to the one
    /// before.
    fn waits_for(&self, late: &Late) -> bool {
        !(self.is_conditional && late.is_conditional)
    }
}

/// A change that was given up and hasn't ended.
pub(super) struct Late {
    is_conditional: bool,
    /// Of the task that goes on with it.
    pulse: Arc<Pulse>,
}

/// Those of each key.
pub(super) type LateByKey = HashMap<String, Vec<Arc<Late>>>;

type Work<T> = Pin<Box<dyn Future<Output = Result<T>> + Send>>;

/// A change that was begun. Dropping it before it ends doesn't stop it.
pub(super) struct Sending<T: Send + 'static> {
    /// `None` once it ends, or if it panicked.
    work: Option<Work<T>>,
    change: Change,
    claims: Arc<Claims>,
    runtime: Handle,
    /// Of the call that began it. The task that goes on with it takes this over, with what it holds.
    pulse: Arc<Pulse>,
}

impl<T: Send + 'static> Future for Sending<T> {
    type Output = Result<T>;

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        // Out of its place meanwhile: nobody can go on with one that panics.
        let Some(mut work) = self.work.take() else {
            return Poll::Ready(Err(anyhow::anyhow!("the change had ended already")));
        };
        let polled = work.as_mut().poll(context);
        if polled.is_pending() {
            self.work = Some(work);
        }
        polled
    }
}

impl<T: Send + 'static> Drop for Sending<T> {
    fn drop(&mut self) {
        let Some(work) = self.work.take() else {
            return;
        };
        let given_up = GivenUp::new(&self.claims, &mut self.change, &self.pulse);
        let rest = async move {
            if let Err(e) = work.await {
                tracing::debug!(target: "s3db::spool", error = %e, "a change that nobody waited for failed");
            }
            drop(given_up);
        };
        self.runtime.spawn(pulse::go_on(Arc::clone(&self.pulse), rest));
    }
}

/// Counts a change among those given up until it is dropped.
struct GivenUp {
    claims: Arc<Claims>,
    size: usize,
    keys: Vec<String>,
    late: Arc<Late>,
}

impl GivenUp {
    fn new(claims: &Arc<Claims>, change: &mut Change, pulse: &Arc<Pulse>) -> Self {
        let keys = std::mem::take(&mut change.keys);
        // The keys are here twice, and in the work itself.
        let size = change.len + CHANGE_OVERHEAD + 4 * keys.iter().map(String::len).sum::<usize>();
        claims.given_up_bytes.fetch_add(size, Ordering::Relaxed);
        let late = Arc::new(Late {
            is_conditional: change.is_conditional,
            pulse: Arc::clone(pulse),
        });
        let mut by_key = claims.late.lock().unwrap_or_else(PoisonError::into_inner);
        for key in &keys {
            by_key.entry(key.clone()).or_default().push(Arc::clone(&late));
        }
        drop(by_key);
        GivenUp {
            claims: Arc::clone(claims),
            size,
            keys,
            late,
        }
    }
}

impl Drop for GivenUp {
    fn drop(&mut self) {
        self.claims.given_up_bytes.fetch_sub(self.size, Ordering::Relaxed);
        let mut by_key = self.claims.late.lock().unwrap_or_else(PoisonError::into_inner);
        for key in &self.keys {
            if let Some(of_key) = by_key.get_mut(key) {
                of_key.retain(|late| !Arc::ptr_eq(late, &self.late));
                if of_key.is_empty() {
                    by_key.remove(key);
                }
            }
        }
        drop(by_key);
        self.claims.released.notify_waiters();
    }
}

/// A change that was sent, and what is held until it ends.
///
/// Whoever gives up on it doesn't stop it, but the runtime that it is in may be shut down. The request was sent then, and
/// nobody will know what became of it.
struct Sent<H> {
    claims: Arc<Claims>,
    has_ended: bool,
    /// Let go of after noting that it was cut off, or whoever waits for it could miss that.
    _held: H,
}

impl<H> Drop for Sent<H> {
    fn drop(&mut self) {
        if !self.has_ended {
            let mut cut_off = self.claims.cut_off.lock().unwrap_or_else(PoisonError::into_inner);
            *cut_off = Some(Instant::now());
        }
    }
}

impl WriteSpool {
    /// Fails while the store may still apply a change that was cut off.
    pub(super) fn ensure_none_cut_off(&self) -> Result<()> {
        let cut_off = *self.claims.cut_off.lock().unwrap_or_else(PoisonError::into_inner);
        let left = cut_off.and_then(|at| MAY_STILL_LAND.checked_sub(at.elapsed()));
        check!(
            Conflict,
            left.is_none(),
            "nothing was done: a runtime was shut down with a write on its way to the store, which may still apply it. It \
             can't any more in {} seconds: try again then",
            left.unwrap_or_default().as_secs() + 1
        );
        Ok(())
    }

    /// Marks a write as on its way, for [`Self::writes_ended`].
    pub(super) fn mark_writing(&self) -> Result<Arc<Claim>> {
        self.claim(&format!("{WRITING}{}", random_op_id()?))
            .context("the id of a write is already in use (random id collision)")
    }

    /// A change that was given up and has to end before `change` is sent.
    pub(super) fn late_before(&self, change: &Change) -> Option<Arc<Late>> {
        let by_key = self.claims.late.lock().unwrap_or_else(PoisonError::into_inner);
        if by_key.is_empty() {
            return None;
        }
        let of_keys = change.keys.iter().filter_map(|key| by_key.get(key));
        of_keys.flatten().find(|late| change.waits_for(late)).cloned()
    }

    /// Waits until there is none of [`Self::late_before`]. Fails if nobody goes on with one.
    pub(super) async fn late_ended(&self, change: &Change) -> Result<()> {
        let mut waiting = Waiting::new(&self.claims);
        loop {
            let released = waiting.released();
            tokio::pin!(released);
            released.as_mut().enable();
            let Some(late) = self.late_before(change) else {
                return Ok(());
            };
            waiting.for_a_while(&late.pulse, released).await?;
        }
    }

    /// Sends `change`, which is what `work` does, and keeps `held` until it ends.
    ///
    /// # Errors
    ///
    /// [`crate::ErrorKind::Overloaded`], with nothing sent, while too many were given up and haven't ended.
    pub(super) fn send<T: Send + 'static>(
        &self,
        change: Change,
        held: impl Send + 'static,
        work: impl Future<Output = Result<T>> + Send + 'static,
    ) -> Result<Sending<T>> {
        let given_up = self.claims.given_up_bytes.load(Ordering::Relaxed);
        check!(
            Overloaded,
            given_up < MAX_GIVEN_UP_BYTES,
            "nothing was sent: {given_up} bytes of memory are taken by writes that their callers gave up on, and that \
             the store hasn't answered yet"
        );
        let runtime = Handle::try_current().context("a write needs a runtime of tokio")?;
        let claims = Arc::clone(&self.claims);
        Ok(Sending {
            work: Some(Box::pin(async move {
                // From here on: before it is polled, nothing was sent.
                let mut sent = Sent {
                    claims,
                    has_ended: false,
                    _held: held,
                };
                let ended = work.await;
                sent.has_ended = true;
                ended
            })),
            change,
            claims: Arc::clone(&self.claims),
            runtime,
            pulse: pulse::current(),
        })
    }
}
