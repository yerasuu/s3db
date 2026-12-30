//! Conditional writes on their way to the store.
//!
//! A request that was sent may be applied whoever waits for its answer, and only its answer tells when that can't
//! happen any more. So one that is given up, by dropping its future, goes on to its end in a task of its own,
//! and whatever has to be held until then is: the mark that [`WriteSpool::writes_ended`] waits for, and the claim
//! of a queued write.

use super::{Claim, Claims, WRITING, WriteSpool, random_op_id};
use crate::backend::Cas;
use crate::error::check;
use anyhow::{Context as _, Result};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::task::{Context, Poll};
use tokio::runtime::Handle;

/// How much memory the writes that were given up may take before no other is begun. While the store
/// doesn't answer, a caller that gives up on each and tries again would otherwise fill it.
const MAX_GIVEN_UP_BYTES: usize = 256 * 1024 * 1024;
/// What a write takes besides its body, by far.
const WRITE_OVERHEAD: usize = 16 * 1024;

type Write = Pin<Box<dyn Future<Output = Result<Cas>> + Send>>;

/// A write that was begun. Dropping it before it ends doesn't stop it.
pub(super) struct Sending {
    /// `None` once it ends, or if it panicked.
    write: Option<Write>,
    size: usize,
    claims: Arc<Claims>,
    runtime: Handle,
}

impl Future for Sending {
    type Output = Result<Cas>;

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        // Out of its place meanwhile: nobody can go on with one that panics.
        let Some(mut write) = self.write.take() else {
            return Poll::Ready(Err(anyhow::anyhow!("the write had ended already")));
        };
        let polled = write.as_mut().poll(context);
        if polled.is_pending() {
            self.write = Some(write);
        }
        polled
    }
}

impl Drop for Sending {
    fn drop(&mut self) {
        let Some(write) = self.write.take() else {
            return;
        };
        let given_up = GivenUp::new(&self.claims, self.size);
        self.runtime.spawn(async move {
            if let Err(e) = write.await {
                tracing::debug!(target: "s3db::spool", error = %e, "a write that nobody waited for failed");
            }
            drop(given_up);
        });
    }
}

/// Counts a write among those given up until it is dropped.
struct GivenUp {
    claims: Arc<Claims>,
    size: usize,
}

impl GivenUp {
    fn new(claims: &Arc<Claims>, size: usize) -> Self {
        claims.given_up_bytes.fetch_add(size, Ordering::Relaxed);
        GivenUp {
            claims: Arc::clone(claims),
            size,
        }
    }
}

impl Drop for GivenUp {
    fn drop(&mut self) {
        self.claims.given_up_bytes.fetch_sub(self.size, Ordering::Relaxed);
    }
}

impl WriteSpool {
    /// Marks a write as on its way, for [`Self::writes_ended`].
    pub(super) fn mark_writing(&self) -> Result<Arc<Claim>> {
        self.claim(&format!("{WRITING}{}", random_op_id()?))
            .context("the id of a write is already in use (random id collision)")
    }

    /// Sends `write`, which has a body of `len` bytes, and keeps `held` until it ends.
    ///
    /// # Errors
    ///
    /// [`crate::ErrorKind::Overloaded`], with nothing sent, while too many were given up and haven't ended.
    pub(super) fn send(
        &self,
        len: usize,
        held: impl Send + 'static,
        write: impl Future<Output = Result<Cas>> + Send + 'static,
    ) -> Result<Sending> {
        let given_up = self.claims.given_up_bytes.load(Ordering::Relaxed);
        check!(
            Overloaded,
            given_up < MAX_GIVEN_UP_BYTES,
            "nothing was sent: {given_up} bytes of memory are taken by writes that their callers gave up on, and that \
             the store hasn't answered yet"
        );
        let runtime = Handle::try_current().context("a write needs a runtime of tokio")?;
        Ok(Sending {
            write: Some(Box::pin(async move {
                let ended = write.await;
                drop(held);
                ended
            })),
            size: len + WRITE_OVERHEAD,
            claims: Arc::clone(&self.claims),
            runtime,
        })
    }
}
