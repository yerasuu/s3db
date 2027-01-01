//! Whether anybody goes on with a call that others wait for.
//!
//! What a call holds is let go of when it ends or is dropped, but a future can also be left as it is: not polled
//! any more, or in a runtime that nobody drives, as one of a single thread once its `block_on` returns.
//! Whoever waited for it would do so for good. Nothing can be done about it from here, as what it began may
//! depend on that runtime and still change the store, so those who wait get an error instead.

use super::Claims;
use crate::error::ErrorKind;
use anyhow::Result;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};
use tokio::sync::futures::Notified;
use tokio::sync::oneshot;
use tokio::task::futures::TaskLocalFuture;

/// How long a call may take to be polled after it was woken before it counts as one that nobody goes on with. Far
/// above what a busy runtime takes, and an error too early costs no more than another try.
const PATIENCE: Duration = Duration::from_secs(5);
/// How often who waits looks at whom it waits for.
const LOOK_AGAIN: Duration = Duration::from_millis(250);

tokio::task_local! {
    /// The call that is being polled, for the claims it takes.
    static CALL: Arc<Pulse>;
}

/// That of the call that is being polled, or one that never counts as stopped.
pub(super) fn current() -> Arc<Pulse> {
    CALL.try_with(Arc::clone).unwrap_or_default()
}

/// When a call was last polled, in time of the system: the clock of a runtime may be paused.
#[derive(Default)]
pub(super) struct Pulse(Mutex<State>);

#[derive(Default)]
struct State {
    /// How many futures have what there is left to do. None after the call was dropped, and what it holds then
    /// is of a job that ends by itself.
    futures: usize,
    is_being_polled: bool,
    polled: Option<Instant>,
    /// When it was woken to see if it is polled, which it wasn't since.
    asked: Option<Instant>,
    waker: Option<Waker>,
}

impl Pulse {
    fn state(&self) -> MutexGuard<'_, State> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether nobody goes on with it. It takes several calls to tell: one of them wakes it, and a later one sees
    /// whether that had any effect. One that counts as stopped is woken again by each call: it may have been long
    /// since the last, and somebody may go on with it again by now.
    fn has_stopped(&self) -> bool {
        let (waker, is_stopped) = {
            let mut state = self.state();
            if state.futures == 0 || state.is_being_polled {
                return false;
            }
            match state.asked {
                Some(asked) if asked.elapsed() < PATIENCE => return false,
                Some(_) => {}
                None if state.polled.is_some_and(|polled| polled.elapsed() < LOOK_AGAIN) => return false,
                None => state.asked = Some(Instant::now()),
            }
            let is_stopped = state.asked.is_some_and(|asked| asked.elapsed() >= PATIENCE);
            (state.waker.clone(), is_stopped)
        };
        if let Some(waker) = waker {
            waker.wake();
        }
        is_stopped
    }
}

/// A call whose [`Pulse`] others can feel.
pub(super) struct Watched<F: Future> {
    pulse: Arc<Pulse>,
    call: Pin<Box<TaskLocalFuture<Arc<Pulse>, F>>>,
}

pub(super) fn watched<F: Future>(call: F) -> Watched<F> {
    go_on(Arc::default(), call)
}

/// What is left of the call that had `pulse`.
pub(super) fn go_on<F: Future>(pulse: Arc<Pulse>, call: F) -> Watched<F> {
    {
        let mut state = pulse.state();
        state.futures += 1;
        state.polled = Some(Instant::now());
        state.asked = None;
    }
    Watched {
        call: Box::pin(CALL.scope(Arc::clone(&pulse), call)),
        pulse,
    }
}

impl<F: Future> Future for Watched<F> {
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        {
            let mut state = self.pulse.state();
            state.is_being_polled = true;
            state.asked = None;
            if !state.waker.as_ref().is_some_and(|last| last.will_wake(context.waker())) {
                state.waker = Some(context.waker().clone());
            }
        }
        let polled = self.call.as_mut().poll(context);
        let mut state = self.pulse.state();
        state.is_being_polled = false;
        state.polled = Some(Instant::now());
        drop(state);
        polled
    }
}

impl<F: Future> Drop for Watched<F> {
    fn drop(&mut self) {
        let mut state = self.pulse.state();
        state.futures -= 1;
        // One that panicked was left as being polled.
        state.is_being_polled = false;
    }
}

/// Somebody who waits for another call to let go of something.
pub(super) struct Waiting<'a> {
    claims: &'a Claims,
    tick: Option<oneshot::Receiver<()>>,
    /// The call that seemed to have stopped at the last look, and since when. One look isn't enough: its runtime may
    /// be driven again, and this one polled before it. Kept weakly rather than by its address, which the pulse of a
    /// later call could get, and with it the doubts about this one.
    doubted: Option<(Weak<Pulse>, Instant)>,
}

impl<'a> Waiting<'a> {
    pub(super) fn new(claims: &'a Claims) -> Self {
        Waiting {
            claims,
            tick: None,
            doubted: None,
        }
    }

    /// What wakes [`Self::for_a_while`]. To be enabled before looking at what is held, or a release in between
    /// would be missed.
    pub(super) fn released(&self) -> Notified<'a> {
        self.claims.released.notified()
    }

    /// Returns when it is worth looking again whether `holder` still holds it.
    ///
    /// # Errors
    ///
    /// [`ErrorKind::Conflict`] if nobody goes on with the call of `holder`.
    pub(super) async fn for_a_while(&mut self, holder: &Arc<Pulse>, released: Pin<&mut Notified<'a>>) -> Result<()> {
        match &self.doubted {
            _ if !holder.has_stopped() => self.doubted = None,
            Some((doubted, since)) if std::ptr::eq(doubted.as_ptr(), Arc::as_ptr(holder)) => {
                if since.elapsed() >= LOOK_AGAIN {
                    return Err(ErrorKind::Conflict.tag(anyhow::anyhow!(
                        "nothing was done: another call through this spool holds what this one needs, and nobody goes \
                         on with it. Its future isn't polled any more, or the runtime it was left in isn't driven, and \
                         what it sent may still get to the store. Go on with it, or drop that runtime, and try again"
                    )));
                }
            }
            _ => self.doubted = Some((Arc::downgrade(holder), Instant::now())),
        }
        let tick = match &mut self.tick {
            Some(tick) => tick,
            none => match tick() {
                Some(tick) => none.insert(tick),
                None => {
                    released.await;
                    return Ok(());
                }
            },
        };
        tokio::select! {
            () = released => {}
            _ = tick => self.tick = None,
        }
        Ok(())
    }
}

/// Ends after [`LOOK_AGAIN`]. `None` if there can't be another thread now.
///
/// Not a timer of tokio, which the runtime may not have, or may have paused, and not a thread of its pool, which
/// would keep a paused clock from moving on, and with it what is waited for.
fn tick() -> Option<oneshot::Receiver<()>> {
    let (done, tick) = oneshot::channel();
    std::thread::Builder::new()
        .name("s3db-spool-wait".into())
        .spawn(move || {
            std::thread::sleep(LOOK_AGAIN);
            // Fails if nobody waits any more.
            let _ = done.send(());
        })
        .ok()?;
    Some(tick)
}
