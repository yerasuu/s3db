//! A limit to how many calls are under way that doesn't shrink with those that nobody goes on with.
//!
//! In place of [`tokio::sync::Semaphore`], whose permits stay with a call left halfway in a runtime that isn't driven any
//! more, and go to one that waits there as soon as it is first in line. Here both lose their place, see [`Pulse`]. It
//! only limits how much is done at once, so a call that was taken for stopped and wasn't goes on without its permit.

use crate::pulse::{self, Pulse, Watched};
use std::collections::BTreeMap;
use std::future::poll_fn;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Poll, Waker};

#[derive(Clone)]
pub(super) struct Permits(Arc<Places>);

struct Places(Mutex<State>);

#[derive(Default)]
struct State {
    /// More than none only while nobody waits.
    free: usize,
    next: u64,
    held: BTreeMap<u64, Arc<Pulse>>,
    /// In the order they came.
    waiting: BTreeMap<u64, Arc<Pulse>>,
    is_watched: bool,
    /// Whether the last look found a stopped call. Others of its runtime may be waiting, and each would have a permit for
    /// a while before it is found out.
    has_found: bool,
}

/// One call's place, waiting or not. Given up when dropped.
pub(super) struct Permit {
    places: Arc<Places>,
    id: u64,
}

impl Permits {
    /// None at all if `limit` is zero.
    pub(super) fn new(limit: usize) -> Self {
        Permits(Arc::new(Places(Mutex::new(State {
            free: limit,
            ..State::default()
        }))))
    }

    /// Waits for a permit for the call that `pulse` follows, and that this is polled by. First come, first served.
    pub(super) async fn acquire(&self, pulse: &Arc<Pulse>) -> Permit {
        let id = self.0.state().enter(pulse);
        let mut permit = self.permit(id);
        poll_fn(|_| {
            let mut state = self.0.state();
            // It was taken for stopped.
            if !state.held.contains_key(&permit.id) && !state.waiting.contains_key(&permit.id) {
                permit.id = state.enter(pulse);
            }
            if state.held.contains_key(&permit.id) {
                return Poll::Ready(());
            }
            if !state.is_watched {
                state.is_watched = pulse::watch(self.0.clone());
            }
            Poll::Pending
        })
        .await;
        permit
    }

    /// Without waiting.
    #[cfg(feature = "streaming")]
    pub(super) fn try_acquire(&self, pulse: &Arc<Pulse>) -> Option<Permit> {
        let mut permit = self.0.state().take(pulse);
        if permit.is_none() {
            // Nobody waits for these, so nobody else would look.
            self.0.look();
            permit = self.0.state().take(pulse);
        }
        permit.map(|id| self.permit(id))
    }

    fn permit(&self, id: u64) -> Permit {
        Permit {
            places: self.0.clone(),
            id,
        }
    }
}

impl Places {
    fn state(&self) -> MutexGuard<'_, State> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl State {
    fn new_id(&mut self) -> u64 {
        self.next += 1;
        self.next
    }

    /// `None` if there is none free.
    fn take(&mut self, pulse: &Arc<Pulse>) -> Option<u64> {
        self.free = self.free.checked_sub(1)?;
        let id = self.new_id();
        self.held.insert(id, Arc::clone(pulse));
        Some(id)
    }

    /// Takes a permit, or the last place in the queue.
    fn enter(&mut self, pulse: &Arc<Pulse>) -> u64 {
        self.take(pulse).unwrap_or_else(|| {
            let id = self.new_id();
            self.waiting.insert(id, Arc::clone(pulse));
            id
        })
    }

    /// Gives what is free to those who wait. To be woken once nothing is locked.
    fn hand_out(&mut self, wakers: &mut Vec<Waker>) {
        while self.free > 0
            && let Some((id, pulse)) = self.waiting.pop_first()
        {
            self.free -= 1;
            wakers.extend(pulse.call());
            self.held.insert(id, pulse);
        }
    }
}

impl Watched for Places {
    fn look(&self) -> bool {
        let mut wakers = Vec::new();
        let mut state = self.state();
        let had = state.held.len();
        state.held.retain(|_, pulse| !pulse.has_stopped(&mut wakers));
        let taken_back = had - state.held.len();
        state.free += taken_back;
        let mut has_found = taken_back > 0;
        // Not at every look: there may be many, all of which it wakes.
        if has_found || state.has_found {
            let waited = state.waiting.len();
            state.waiting.retain(|_, pulse| !pulse.has_stopped(&mut wakers));
            has_found |= state.waiting.len() < waited;
        }
        state.has_found = has_found;
        state.hand_out(&mut wakers);
        state.is_watched = !state.waiting.is_empty();
        let is_watched = state.is_watched;
        drop(state);
        wakers.into_iter().for_each(Waker::wake);
        is_watched
    }
}

impl Drop for Permit {
    fn drop(&mut self) {
        let mut wakers = Vec::new();
        let mut state = self.places.state();
        // Neither if it was taken back.
        if state.held.remove(&self.id).is_some() {
            state.free += 1;
            state.hand_out(&mut wakers);
        } else {
            state.waiting.remove(&self.id);
        }
        drop(state);
        wakers.into_iter().for_each(Waker::wake);
    }
}
