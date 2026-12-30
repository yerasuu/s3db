//! Telling a call that takes its time from one that nobody goes on with.
//!
//! A runtime may stop being driven without being shut down: one of a single thread, once its `block_on` returns. Its
//! calls are then left halfway, neither dropped nor going on, and what they hold is missing from everybody else. The
//! same goes for a call that its task has stopped polling and keeps. So whoever hands something out for the length of
//! a call has it followed by a [`Pulse`], and takes it back from one that has stopped.
//!
//! To find out, the call is woken: one that is being gone on with is polled then, however long what it waits for takes.
//!
//! Whoever waits for something can't look after that alone, as its own runtime may have no timer, or a paused one. A
//! thread does it, see [`watch`], there only while somebody waits.

use anyhow::Result;
use std::future::poll_fn;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Waker};
use std::thread;
use std::time::{Duration, Instant};

/// How long a runtime may take to poll a call that was woken before that counts as stopped. One that was only busy goes
/// on all the same, see what each owner does about that.
const PATIENCE: Duration = Duration::from_millis(250);

/// Follows one call.
#[derive(Debug)]
pub(crate) struct Pulse(Mutex<State>);

/// In time of the system: the clock of a runtime may be paused.
#[derive(Debug)]
struct State {
    polled: Instant,
    /// When it was woken to see if it is polled, which it wasn't since.
    asked: Option<Instant>,
    waker: Option<Waker>,
    is_being_polled: bool,
}

impl Pulse {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Pulse(Mutex::new(State {
            polled: Instant::now(),
            asked: None,
            waker: None,
            is_being_polled: false,
        })))
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Runs `call`, the one this follows.
    pub(crate) async fn follow<T>(&self, call: impl Future<Output = T>) -> T {
        let mut call = pin!(call);
        poll_fn(|context| {
            let _polling = Polling::begin(self, context);
            call.as_mut().poll(context)
        })
        .await
    }

    /// Whether nobody goes on with the call. It takes two looks at least, [`PATIENCE`] apart: the first one asks, by a
    /// waker that is added to `wakers`. Wake those with nothing locked: that may drop calls, and so give back what they
    /// have.
    pub(crate) fn has_stopped(&self, wakers: &mut Vec<Waker>) -> bool {
        let mut state = self.state();
        if state.is_being_polled {
            return false;
        }
        if let Some(asked) = state.asked {
            return asked.elapsed() >= PATIENCE;
        }
        if state.polled.elapsed() >= PATIENCE {
            state.asked = Some(Instant::now());
            wakers.extend(state.waker.clone());
        }
        false
    }

    /// Has the call polled, which has something to go on with. The waker is as in [`Self::has_stopped`], which this counts
    /// as the first look of.
    pub(crate) fn call(&self) -> Option<Waker> {
        let mut state = self.state();
        state.asked.get_or_insert_with(Instant::now);
        state.waker.clone()
    }
}

/// While a call is being polled, also if that panics.
struct Polling<'a>(&'a Pulse);

impl<'a> Polling<'a> {
    fn begin(pulse: &'a Pulse, context: &Context<'_>) -> Self {
        let mut state = pulse.state();
        state.is_being_polled = true;
        state.asked = None;
        let is_known = state.waker.as_ref().is_some_and(|last| last.will_wake(context.waker()));
        // Dropped after the lock, as the last of a task drops that.
        let _last = (!is_known).then(|| state.waker.replace(context.waker().clone()));
        drop(state);
        Polling(pulse)
    }
}

impl Drop for Polling<'_> {
    fn drop(&mut self) {
        let mut state = self.0.state();
        state.is_being_polled = false;
        state.polled = Instant::now();
    }
}

/// Whether the future of a call was dropped, for the job of that call to know.
///
/// To be asked with the lock held that the job works under: whoever dropped it may have gone on to change the same thing,
/// and this must not come after that. If it is dropped later, what they do waits for the lock.
#[derive(Debug, Clone, Default)]
pub(crate) struct GivenUp(Arc<AtomicBool>);

/// Has the call given up when dropped.
pub(crate) struct Caller(GivenUp);

impl GivenUp {
    /// For the future of the call to keep.
    pub(crate) fn unless_kept(&self) -> Caller {
        Caller(self.clone())
    }

    pub(crate) fn refuse(&self) -> Result<()> {
        anyhow::ensure!(!self.0.load(Ordering::Acquire), "nobody waits for this call any more");
        Ok(())
    }
}

impl Drop for Caller {
    fn drop(&mut self) {
        self.0.0.store(true, Ordering::Release);
    }
}

/// Something that others wait for while a call has it.
pub(crate) trait Watched: Send + Sync {
    /// Takes back what stopped calls have. Returns whether to look again, for which somebody has to wait still.
    fn look(&self) -> bool;
}

struct Watch {
    watched: Vec<Arc<dyn Watched>>,
    is_running: bool,
}

static WATCH: Mutex<Watch> = Mutex::new(Watch {
    watched: Vec::new(),
    is_running: false,
});

fn lock_watch() -> MutexGuard<'static, Watch> {
    WATCH.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Looks after `watched` every [`PATIENCE`], until it says that there is no need. Not to be asked for again before, or
/// they add up. One thread does it for all. Returns
/// `false` if it couldn't be started.
pub(crate) fn watch(watched: Arc<dyn Watched>) -> bool {
    let mut watch = lock_watch();
    if !watch.is_running {
        let watcher = thread::Builder::new().name("s3db-pulse".into()).spawn(keep_watch);
        if watcher.is_err() {
            return false;
        }
        watch.is_running = true;
    }
    watch.watched.push(watched);
    true
}

fn keep_watch() {
    loop {
        thread::sleep(PATIENCE);
        let mut watched = std::mem::take(&mut lock_watch().watched);
        // With nothing locked: it may drop calls, whose end may have somebody else watched.
        watched.retain(|watched| watched.look());
        let mut watch = lock_watch();
        watch.watched.append(&mut watched);
        if watch.watched.is_empty() {
            watch.is_running = false;
            return;
        }
    }
}
