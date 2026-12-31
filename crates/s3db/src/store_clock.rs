//! Makes up for a machine whose clock is wrong, by going by the store's.
//!
//! Ages and deadlines are shared by all the machines that use a bucket. One that is ahead would delete for good what
//! isn't old enough yet, and one that is behind would write times in the past, by which a machine that is right deletes
//! too early. No request fails over it: the SDK signs with the time of the store once that turns one down.
//!
//! The store says its time in the `Date` of every answer, so looking at it takes no request. What the driver has heard is
//! kept with the backend, in [`Readings`], and not with the task: whoever asks finds it, whatever task the answer came to.
//!
//! **Which `Date` counts.** One of a successful answer (or of "there is no such object", or of a condition that isn't
//! met, for which the store has checked the signature too) that isn't from a cache, came within a minute, says a
//! time that is possible at all, and agrees with the time that the request was signed with. The SDK signs with the last
//! `Date` it has seen, and S3, R2 and MinIO refuse a signature that is a quarter of an hour off. So with them it is the
//! store that has confirmed that time; with one that takes any, it takes two answers in a row that say the same. One bad
//! answer changes nothing either way.
//!
//! **If two that count contradict each other**, both are gone by for [`REMEMBERED`]: what is deleted for its age goes by
//! the earlier, and what is written gets the later. Both delete less.
//!
//! A difference of up to [`TOLERATED`] is left alone: clocks that are kept in time differ by far less, and the ages
//! that sweeps go by are far longer.

use crate::backend::Backend;
use crate::clock;
use anyhow::Result;
use futures::future::BoxFuture;
use std::cell::RefCell;
use std::future::Future;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const TOLERATED: Duration = Duration::from_secs(5 * 60);
/// How much earlier than it is an answer may say it is: a `Date` has whole seconds, and is as old as the answer took. So
/// of two that differ by no more, the later is the better, and going by it the time never goes back: what is written
/// after something else would have an earlier time.
const INACCURACY: Duration = Duration::from_secs(60);
/// Long enough for one server of several, with a clock of its own, to answer again meanwhile.
const REMEMBERED: Duration = Duration::from_secs(3600);
/// Requests made only to learn the time. The second is for a store that takes any signature, see the module.
const MAX_ASKED: u32 = 2;
/// 2026-01-01. No store that this version talks to is earlier than the version.
const EARLIEST_POSSIBLE: Duration = Duration::from_secs(1_767_225_600);
/// 2100-01-01.
const LATEST_POSSIBLE: Duration = Duration::from_secs(4_102_444_800);

tokio::task_local! {
    /// Set while a backend is asked for its clock, or a sweep is listing.
    static TOLD: RefCell<Option<StoreClock>>;
}

/// What a driver of a store with a clock of its own keeps.
#[derive(Clone)]
pub(crate) struct StoreClock {
    readings: Arc<Readings>,
    /// Makes the cheapest request there is that ends in [`Readings::answered`].
    ask: Arc<dyn Fn() -> BoxFuture<'static, ()> + Send + Sync>,
}

impl StoreClock {
    pub(crate) fn new(
        readings: Arc<Readings>,
        ask: impl Fn() -> BoxFuture<'static, ()> + Send + Sync + 'static,
    ) -> Self {
        StoreClock {
            readings,
            ask: Arc::new(ask),
        }
    }

    /// For a driver to call in [`Backend::max_list_bytes`] and in its listings, which is where [`Self::of`] and [`listed`]
    /// ask.
    pub(crate) fn tell(&self) {
        // Nobody is asking in any other call.
        let _ = TOLD.try_with(|told| told.replace(Some(self.clone())));
    }

    /// The one of the store under `backend`. `None` if it has none, as the local engines, or if a decorator from
    /// outside this crate doesn't forward [`Backend::max_list_bytes`].
    ///
    /// By way of that method and not one of its own, which such a decorator wouldn't know of. It isn't `async`, so no
    /// decorator can run it in another task, where this wouldn't be seen.
    fn of(backend: &dyn Backend) -> Option<Self> {
        TOLD.sync_scope(RefCell::default(), || {
            let _ = backend.max_list_bytes();
            TOLD.with(RefCell::take)
        })
    }

    async fn learn(&self) {
        while self.readings.has_to_ask() {
            (self.ask)().await;
            self.readings.lock().asked += 1;
        }
    }
}

/// What the answers of a store have said of its clock.
#[derive(Debug, Default)]
pub(crate) struct Readings(Mutex<State>);

#[derive(Debug, Default)]
struct State {
    known: Option<Known>,
    /// The last answer that should have said the time didn't, or not one that is possible.
    is_silent: bool,
    asked: u32,
    has_warned_of_machine: bool,
    has_warned_of_store: bool,
}

#[derive(Debug, Clone, Copy)]
struct Known {
    earliest: Reading,
    latest: Reading,
    /// By both clocks of this machine: they part when the first is set.
    wall: SystemTime,
    at: Instant,
}

#[derive(Debug, Clone, Copy)]
struct Reading {
    /// How much later it is for the store, 0 if that is [`TOLERATED`].
    offset_ms: i64,
    at: Instant,
}

impl State {
    /// An offset is from this machine's clock, so it is worth nothing once that has been set, by hand or because it had
    /// no time yet when the machine started: added to the right time, it would give a wrong one. The other clock doesn't
    /// run while the machine is suspended, which looks the same, and then the time is learned again for nothing.
    fn forget_if_clock_was_set(&mut self, wall: SystemTime, at: Instant) {
        let was_set = self.known.is_some_and(|known| {
            let elapsed = at.saturating_duration_since(known.at);
            known
                .wall
                .checked_add(elapsed)
                .is_none_or(|expected| offset_ms(expected, wall) != 0)
        });
        if was_set {
            *self = State::default();
        }
    }
}

impl Known {
    fn with(known: Option<Self>, read: Reading, wall: SystemTime) -> Self {
        let choose = |kept: Option<Reading>, goes_further: fn(i64, i64) -> bool| {
            let Some(kept) = kept else { return read };
            let earlier_by = kept.offset_ms.saturating_sub(read.offset_ms);
            if (0..=millis(INACCURACY)).contains(&earlier_by) {
                return Reading { at: read.at, ..kept };
            }
            let contradicts = earlier_by.unsigned_abs() > millis(TOLERATED).unsigned_abs();
            let is_recent = read.at.saturating_duration_since(kept.at) < REMEMBERED;
            match contradicts && is_recent && !goes_further(read.offset_ms, kept.offset_ms) {
                true => kept,
                false => read,
            }
        };
        Known {
            earliest: choose(known.map(|known| known.earliest), |new, old| new < old),
            latest: choose(known.map(|known| known.latest), |new, old| new > old),
            wall,
            at: read.at,
        }
    }
}

impl Readings {
    fn lock(&self) -> MutexGuard<'_, State> {
        // Nothing panics halfway through a change, and any state is one to go on from.
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn known(&self) -> Option<Known> {
        let mut state = self.lock();
        state.forget_if_clock_was_set(SystemTime::now(), Instant::now());
        state.known
    }

    fn has_to_ask(&self) -> bool {
        let is_known = self.known().is_some();
        let state = self.lock();
        !is_known && !state.is_silent && state.asked < MAX_ASKED
    }

    /// Takes note of an answer that has just arrived, with the time it says and the one its request was signed with. Which
    /// answers it is for, the module says.
    pub(crate) fn answered(&self, date: Option<SystemTime>, signed: Option<SystemTime>) {
        let (wall, at) = (SystemTime::now(), Instant::now());
        let possible = UNIX_EPOCH + EARLIEST_POSSIBLE..UNIX_EPOCH + LATEST_POSSIBLE;
        let date = date.filter(|date| possible.contains(date));
        let mut state = self.lock();
        state.forget_if_clock_was_set(wall, at);
        state.is_silent = date.is_none();
        let (Some(date), Some(signed)) = (date, signed) else {
            return;
        };
        if offset_ms(signed, date) != 0 {
            return;
        }
        let read = Reading {
            offset_ms: offset_ms(wall, date),
            at,
        };
        state.known = Some(Known::with(state.known, read, wall));
        let warns = read.offset_ms != 0 && !std::mem::replace(&mut state.has_warned_of_machine, true);
        drop(state);
        if warns {
            tracing::warn!(
                target: "s3db::clock",
                seconds = read.offset_ms.unsigned_abs() / 1000,
                is_ahead = read.offset_ms < 0,
                "the clock of this machine is wrong by that of the store, which is used instead: set it"
            );
        }
    }
}

fn millis(duration: Duration) -> i64 {
    i64::try_from(duration.as_millis()).unwrap_or(i64::MAX)
}

/// How much later `there` is, 0 if that is [`TOLERATED`].
fn offset_ms(here: SystemTime, there: SystemTime) -> i64 {
    let (apart, sign) = match there.duration_since(here) {
        Ok(later) => (later, 1),
        Err(earlier) => (earlier.duration(), -1),
    };
    if apart <= TOLERATED { 0 } else { sign * millis(apart) }
}

fn shifted(time: SystemTime, offset_ms: i64) -> SystemTime {
    let offset = Duration::from_millis(offset_ms.unsigned_abs());
    let shifted = match offset_ms < 0 {
        true => time.checked_sub(offset),
        false => time.checked_add(offset),
    };
    shifted.unwrap_or(time)
}

/// The time to write in what `backend` stores. If the store hasn't said it and doesn't when asked, that of this machine:
/// there is no other.
///
/// Not to be compared with a reading of [`clock::now_ms`], nor with one of its own from before to tell how long something
/// takes in this process: the store may have been heard for the first time in between.
pub(crate) async fn now(backend: &dyn Backend) -> SystemTime {
    let offset_ms = offset_to_write_ms(backend).await;
    shifted(SystemTime::now(), offset_ms)
}

/// How much later than this machine's clock what is written is.
async fn offset_to_write_ms(backend: &dyn Backend) -> i64 {
    let Some(clock) = StoreClock::of(backend) else {
        return 0;
    };
    clock.learn().await;
    clock.readings.known().map_or(0, |known| known.latest.offset_ms)
}

/// `time`, which an application has given by this machine's clock, by that of [`now`].
pub(crate) async fn from_machine(backend: &dyn Backend, time: SystemTime) -> SystemTime {
    shifted(time, offset_to_write_ms(backend).await)
}

/// The opposite of [`from_machine`], for an application that compares it with its own clock.
pub(crate) async fn to_machine(backend: &dyn Backend, time: SystemTime) -> SystemTime {
    shifted(time, offset_to_write_ms(backend).await.saturating_neg())
}

/// [`now`], in milliseconds since the Unix epoch.
pub(crate) async fn now_ms(backend: &dyn Backend) -> u64 {
    clock::to_ms(now(backend).await)
}

/// The time to tell by whether something that isn't deleted for its age is over: a lease, or a transaction that nobody
/// finishes. As [`now_ms`], but the earlier one if the store contradicts itself.
pub(crate) async fn now_to_compare_ms(backend: &dyn Backend) -> u64 {
    let offset_ms = match StoreClock::of(backend) {
        Some(clock) => {
            clock.learn().await;
            clock.readings.known().map_or(0, |known| known.earliest.offset_ms)
        }
        None => 0,
    };
    clock::to_ms(shifted(SystemTime::now(), offset_ms))
}

/// Runs `listing`, whose keys are to be deleted if they are old enough, and says by what time to tell that.
///
/// It is after a listing so that the store has just said it. That also finds the clock under a decorator from outside
/// this crate that doesn't forward [`Backend::max_list_bytes`], unless that runs the call in another task.
///
/// # Errors
///
/// Those of `listing`.
pub(crate) async fn listed<T>(
    backend: &dyn Backend,
    listing: impl Future<Output = Result<T>>,
) -> Result<(T, SweepTime)> {
    let (listed, told) = TOLD
        .scope(RefCell::default(), async {
            let listed = listing.await;
            (listed, TOLD.with(RefCell::take))
        })
        .await;
    let listed = listed?;
    let Some(clock) = StoreClock::of(backend).or(told) else {
        return Ok((listed, SweepTime { offset_ms: Some(0) }));
    };
    clock.learn().await;
    let offset_ms = clock.readings.known().map(|known| known.earliest.offset_ms);
    if offset_ms.is_none() && !std::mem::replace(&mut clock.readings.lock().has_warned_of_store, true) {
        tracing::warn!(
            target: "s3db::clock",
            "the store doesn't say what time it is, or not twice the same (check the S3 endpoint/proxy): nothing is \
             deleted for its age"
        );
    }
    Ok((listed, SweepTime { offset_ms }))
}

/// What a sweep goes by. The time of a machine that nothing tells to be right is no reason to delete anything for good,
/// so if the store has a clock and hasn't said its time, this is before everything and nothing is old enough.
#[derive(Debug, Clone, Copy)]
pub(crate) struct SweepTime {
    offset_ms: Option<i64>,
}

impl SweepTime {
    pub(crate) fn now_ms(self) -> u64 {
        self.offset_ms
            .map_or(0, |offset_ms| clock::to_ms(shifted(SystemTime::now(), offset_ms)))
    }

    /// For a time that a caller has given as the present one. It may be anything, as that of a replay, so it isn't
    /// replaced. But it usually comes from this machine's clock: if that is ahead, it is taken back by as much. If that
    /// is behind it stays, which only deletes later.
    pub(crate) fn given_ms(self, now: SystemTime) -> u64 {
        self.offset_ms
            .map_or(0, |offset_ms| clock::to_ms(shifted(now, offset_ms.min(0))))
    }
}
