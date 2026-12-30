//! A limit to how many calls are under way that doesn't shrink with those that nobody goes on with.
//!
//! In place of [`tokio::sync::Semaphore`], whose permits stay with a call left halfway in a runtime that isn't driven any
//! more, and go to one that waits there as soon as it is first in line. Here both lose their place, see [`Pulse`].
//!
//! A call that was taken for stopped and wasn't goes on without its permit. So this only limits how much is done at once,
//! or says whose turn it is: whatever mustn't be done twice needs something else that sees to it, once the permit is
//! there. What a job does is under a lock of its own, for one, and what is sent goes by a condition.

use crate::pulse::{self, Pulse, Watched};
use std::collections::BTreeMap;
use std::future::poll_fn;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::task::{Poll, Waker};

#[derive(Debug, Clone)]
pub(crate) struct Permits(Arc<Places>);

/// What there is of [`Permits`], for as long as anybody has one or waits for it.
#[derive(Debug)]
pub(crate) struct Places(Mutex<State>);

#[derive(Debug, Default)]
struct State {
    /// Never enough for the first who waits.
    free: usize,
    next: u64,
    held: BTreeMap<u64, Place>,
    /// In the order they came.
    waiting: BTreeMap<u64, Place>,
    is_watched: bool,
    /// Whether the last look found a stopped call. Others of its runtime may be waiting, and each would have a permit for
    /// a while before it is found out.
    has_found: bool,
}

#[derive(Debug, Clone)]
struct Place {
    call: Arc<Pulse>,
    /// How many permits it takes.
    count: usize,
}

/// One call's place, waiting or not. Given up when dropped.
#[derive(Debug)]
pub(crate) struct Permit {
    places: Arc<Places>,
    id: u64,
}

impl Permits {
    /// None at all if `limit` is zero.
    pub(crate) fn new(limit: usize) -> Self {
        Permits(Arc::new(Places(Mutex::new(State {
            free: limit,
            ..State::default()
        }))))
    }

    pub(crate) fn downgrade(&self) -> Weak<Places> {
        Arc::downgrade(&self.0)
    }

    /// `None` once nobody has any.
    pub(crate) fn upgrade(places: &Weak<Places>) -> Option<Self> {
        places.upgrade().map(Permits)
    }

    /// Waits for a permit for the call that `pulse` follows, and that this is polled by. First come, first served.
    pub(crate) async fn acquire(&self, pulse: &Arc<Pulse>) -> Permit {
        self.acquire_many(pulse, 1).await
    }

    /// [`Self::acquire`] for `count` permits at once. There must be as many.
    pub(crate) async fn acquire_many(&self, pulse: &Arc<Pulse>, count: usize) -> Permit {
        let place = Place {
            call: Arc::clone(pulse),
            count,
        };
        let id = self.0.state().enter(&place);
        let mut permit = self.permit(id);
        poll_fn(|_| {
            let mut state = self.0.state();
            // It was taken for stopped.
            if !state.held.contains_key(&permit.id) && !state.waiting.contains_key(&permit.id) {
                permit.id = state.enter(&place);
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
    pub(crate) fn try_acquire(&self, pulse: &Arc<Pulse>) -> Option<Permit> {
        let place = Place {
            call: Arc::clone(pulse),
            count: 1,
        };
        let mut permit = self.0.state().take(&place);
        if permit.is_none() {
            // Nobody waits for these, so nobody else would look.
            self.0.look();
            permit = self.0.state().take(&place);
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

    /// `None` if there aren't enough.
    fn take(&mut self, place: &Place) -> Option<u64> {
        self.free = self.free.checked_sub(place.count)?;
        let id = self.new_id();
        self.held.insert(id, place.clone());
        Some(id)
    }

    /// Takes the permits, or the last place in the queue.
    fn enter(&mut self, place: &Place) -> u64 {
        // Not ahead of one who waits for more of them.
        let taken = if self.waiting.is_empty() {
            self.take(place)
        } else {
            None
        };
        taken.unwrap_or_else(|| {
            let id = self.new_id();
            self.waiting.insert(id, place.clone());
            id
        })
    }

    /// Gives what is free to those who wait. To be woken once nothing is locked.
    fn hand_out(&mut self, wakers: &mut Vec<Waker>) {
        while let Some(first) = self.waiting.first_entry()
            && first.get().count <= self.free
        {
            let (id, place) = first.remove_entry();
            self.free -= place.count;
            wakers.extend(place.call.call());
            self.held.insert(id, place);
        }
    }

    /// Those who stopped lose what they have. Returns whether there were any.
    fn take_back(&mut self, wakers: &mut Vec<Waker>) -> bool {
        let had = self.held.len();
        let free = &mut self.free;
        self.held.retain(|_, place| {
            let has_stopped = place.call.has_stopped(wakers);
            if has_stopped {
                *free += place.count;
            }
            !has_stopped
        });
        self.held.len() < had
    }
}

impl Watched for Places {
    fn look(&self) -> bool {
        let mut wakers = Vec::new();
        let mut state = self.state();
        let mut has_found = state.take_back(&mut wakers);
        // Not at every look: there may be many, all of which it wakes.
        if has_found || state.has_found {
            let waited = state.waiting.len();
            state.waiting.retain(|_, place| !place.call.has_stopped(&mut wakers));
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
        if let Some(place) = state.held.remove(&self.id) {
            state.free += place.count;
        } else {
            state.waiting.remove(&self.id);
        }
        // Also if it only waited: it may have been for more than those behind it.
        state.hand_out(&mut wakers);
        drop(state);
        wakers.into_iter().for_each(Waker::wake);
    }
}
