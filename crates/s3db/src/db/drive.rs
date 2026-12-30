//! Work that a task of a runtime does, and that can be taken from it.
//!
//! A runtime may stop being driven without being shut down: one of a single thread, once its `block_on`
//! returns. Its tasks are then left halfway, holding whatever they hold, and not even aborting one frees it.
//! So the work of one that others depend on is kept where any thread gets at it.

use crate::error::ErrorKind;
use anyhow::Result;
use std::future::poll_fn;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, TryLockError};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};
use tokio::runtime::{self, Handle};

/// How long a runtime may take to run a task that was woken before it counts as one that nobody drives. If it
/// was only busy no harm is done, but what was halfway is done again.
pub(super) const PATIENCE: Duration = Duration::from_millis(250);

/// The runtime that this is polled in.
///
/// # Errors
///
/// If there is none. Asking tokio for it would panic, and whoever does may have something locked.
pub(super) fn here() -> Result<Handle> {
    Handle::try_current()
        .map_err(|error| ErrorKind::InvalidInput.context(error, "the call isn't polled in a runtime of tokio"))
}

/// Waits for `time`, also if it is polled in another runtime halfway. A timer of tokio is of the one it was first
/// polled in: it doesn't end if nobody drives that one, and panics if it was shut down.
///
/// # Errors
///
/// As [`here`], whenever it is polled.
pub(super) async fn sleep(time: Duration) -> Result<()> {
    let start = tokio::time::Instant::now();
    let mut timer: Option<(runtime::Id, Pin<Box<tokio::time::Sleep>>)> = None;
    poll_fn(|context| {
        let here = match here() {
            Ok(here) => here.id(),
            Err(error) => return Poll::Ready(Err(error)),
        };
        let (_, timer) = match &mut timer {
            Some(timer) if timer.0 == here => timer,
            other => {
                let left = time.saturating_sub(start.elapsed());
                other.insert((here, Box::pin(tokio::time::sleep(left))))
            }
        };
        timer.as_mut().poll(context).map(Ok)
    })
    .await
}

type Work<T> = Pin<Box<dyn Future<Output = T> + Send>>;

/// Work within reach of every thread. There is none before [`Self::put`], once it ends, or once it was taken.
pub(super) struct Reachable<T> {
    /// Locked for as long as the work is being polled.
    work: Mutex<Option<Work<T>>>,
    watch: Mutex<Watch>,
}

/// In time of the system: the clock of each runtime may be paused on its own.
struct Watch {
    patience: Duration,
    /// Or put here, while there is no waker.
    polled: Instant,
    /// When it was woken to see if it is polled, which it wasn't since.
    asked: Option<Instant>,
    waker: Option<Waker>,
    is_being_polled: bool,
}

impl<T> Reachable<T> {
    /// With `patience` instead of [`PATIENCE`].
    pub(super) fn new(patience: Duration) -> Self {
        Reachable {
            work: Mutex::new(None),
            watch: Mutex::new(Watch {
                patience,
                polled: Instant::now(),
                asked: None,
                waker: None,
                is_being_polled: false,
            }),
        }
    }

    fn watch(&self) -> MutexGuard<'_, Watch> {
        self.watch.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(super) fn set_patience(&self, patience: Duration) {
        self.watch().patience = patience;
    }

    /// For whoever finds the work dropped halfway. Then it panicked, and would again if somebody went on with it.
    pub(super) fn has_panicked(&self) -> bool {
        self.watch().is_being_polled
    }

    pub(super) fn put(&self, work: impl Future<Output = T> + Send + 'static) {
        *self.work.lock().unwrap_or_else(PoisonError::into_inner) = Some(Box::pin(work));
    }

    /// Takes the work for good, unless it is being polled right now.
    pub(super) fn take(&self) -> Option<Work<T>> {
        match self.work.try_lock() {
            Ok(mut work) => work.take(),
            Err(TryLockError::Poisoned(poisoned)) => poisoned.into_inner().take(),
            Err(TryLockError::WouldBlock) => None,
        }
    }

    /// Takes the work if its runtime doesn't go on with it, or returns when to look again. It takes two calls
    /// at least: the first one wakes the task, and whether that has any effect is seen in a later one, of
    /// anybody.
    pub(super) fn take_if_stopped(&self) -> Result<Work<T>, Duration> {
        let waker = {
            let mut watch = self.watch();
            let since = watch.asked.unwrap_or(watch.polled).elapsed();
            let patience = match watch.waker {
                Some(_) => watch.patience,
                // It has done nothing yet, so whoever takes it gains nothing over a runtime that is only late.
                None => watch.patience * 2,
            };
            if since < patience {
                return Err(patience - since);
            }
            if watch.asked.is_some() {
                None
            } else {
                watch.asked = Some(Instant::now());
                Some(watch.waker.clone())
            }
        };
        match waker {
            None => self.take().ok_or(PATIENCE),
            Some(waker) => {
                // Without one the task is yet to run for the first time, and nothing has to wake it.
                if let Some(waker) = waker {
                    waker.wake();
                }
                Err(PATIENCE)
            }
        }
    }
}

/// What a task has to do: go on with the work while it is there. `None` if it was taken.
pub(super) struct Drive<T>(pub(super) Arc<Reachable<T>>);

impl<T> Future for Drive<T> {
    type Output = Option<T>;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        let mut work = self.0.work.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(left) = work.as_mut() else {
            return Poll::Ready(None);
        };
        {
            let mut watch = self.0.watch();
            watch.polled = Instant::now();
            watch.asked = None;
            watch.is_being_polled = true;
            if !watch.waker.as_ref().is_some_and(|last| last.will_wake(context.waker())) {
                watch.waker = Some(context.waker().clone());
            }
        }
        let polled = left.as_mut().poll(context);
        self.0.watch().is_being_polled = false;
        if polled.is_ready() {
            *work = None;
        }
        polled.map(Some)
    }
}

impl<T> Drop for Drive<T> {
    /// With the task, or it would outlive the runtime when that is shut down.
    fn drop(&mut self) {
        let work = self.0.work.lock().unwrap_or_else(PoisonError::into_inner).take();
        drop(work);
    }
}
