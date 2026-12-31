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
//! **If two that count contradict each other**, both are remembered for [`REMEMBERED`], and unless something else says the
//! time, what is deleted for its age goes by the earlier, and what is written gets the later. Both delete less.
//!
//! The store may be the one that is wrong, so its time isn't used for differing from the machine's alone: [`verdict`] says
//! what for. For as long as any clock is wrong an error is logged, every [`LOG_EVERY`] at most.
//!
//! Every time here counts from the Unix epoch, and those that come from outside are in UTC by their format (`Date` is GMT,
//! and one that says another zone isn't read), so no zone of this machine changes anything.
//!
//! A difference of up to [`TOLERATED`] is left alone: clocks that are kept in time differ by far less, and the ages
//! that sweeps go by are far longer.

mod time_server;
mod verdict;

pub(crate) use time_server::TimeServer;
pub use verdict::{ClockStatus, ClockVerdict};

use crate::backend::Backend;
use crate::clock;
use anyhow::Result;
use futures::future::BoxFuture;
use std::cell::RefCell;
use std::future::Future;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use verdict::{Heard, Judged};

const TOLERATED: Duration = Duration::from_secs(5 * 60);
pub(crate) const TOLERATED_MS: u64 = 5 * 60 * 1000;
/// How much earlier than it is an answer may say it is: a `Date` has whole seconds, and is as old as the answer took. So
/// of two that differ by no more, the later is the better, and going by it the time never goes back: what is written
/// after something else would have an earlier time.
const INACCURACY: Duration = Duration::from_secs(60);
/// Long enough for one server of several, with a clock of its own, to answer again meanwhile.
const REMEMBERED: Duration = Duration::from_secs(3600);
/// How often the time servers are asked, and how soon again if none answers.
const ASK_SERVERS_EVERY: Duration = REMEMBERED;
const ASK_SILENT_SERVERS_EVERY: Duration = Duration::from_secs(60);
/// How often the same is said in the log.
const LOG_EVERY: Duration = Duration::from_secs(60);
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
    servers: Arc<[TimeServer]>,
    /// Held while they are asked, so that the others that need the time wait for the answer.
    asking_servers: Arc<tokio::sync::Mutex<()>>,
}

impl StoreClock {
    pub(crate) fn new(
        readings: Arc<Readings>,
        ask: impl Fn() -> BoxFuture<'static, ()> + Send + Sync + 'static,
    ) -> Self {
        StoreClock {
            readings,
            ask: Arc::new(ask),
            servers: Arc::default(),
            asking_servers: Arc::default(),
        }
    }

    pub(crate) fn with_time_servers(self, servers: Vec<TimeServer>) -> Self {
        self.readings.lock().waits_for_servers = !servers.is_empty();
        StoreClock {
            servers: servers.into(),
            ..self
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
        if self.servers.is_empty() || !self.readings.has_to_ask_servers() {
            return;
        }
        let _asking = self.asking_servers.lock().await;
        if !self.readings.has_to_ask_servers() {
            return;
        }
        let answers = futures::future::join_all(self.servers.iter().map(TimeServer::ask)).await;
        let offsets_ms = answers.into_iter().zip(self.servers.iter()).filter_map(|(answer, server)| {
            answer
                .inspect_err(|error| {
                    tracing::warn!(target: "s3db::clock", ?server, cause = %format!("{error:#}"), "a time server doesn't say what time it is");
                })
                .ok()
        });
        self.readings.servers_answered(offsets_ms.collect());
    }

    /// What there is to go by, once everything that can tell has been asked.
    async fn judged(&self) -> Judged {
        self.learn().await;
        self.readings.judged()
    }

    /// Whether what the store says of its time can't be used to tell how old something is.
    pub(crate) fn is_store_doubted(&self) -> bool {
        matches!(
            self.readings.judged().verdict,
            ClockVerdict::StoreWrong | ClockVerdict::BothWrong | ClockVerdict::Undecided
        )
    }
}

/// What the answers of a store have said of its clock.
#[derive(Debug, Default)]
pub(crate) struct Readings {
    state: Mutex<State>,
    /// See [`verdict`].
    is_store_kept: bool,
}

#[derive(Debug, Default)]
struct State {
    known: Option<Known>,
    /// What the time servers have said, each as how much later it is than this machine.
    servers_ms: Vec<i64>,
    servers_asked_at: Option<Instant>,
    /// There are some, and they haven't been asked.
    waits_for_servers: bool,
    alarm: Option<Alarm>,
    /// The last answer that should have said the time didn't, or not one that is possible.
    is_silent: bool,
    asked: u32,
    has_warned_of_store: bool,
}

/// That the clocks differ.
#[derive(Debug, Clone, Copy)]
struct Alarm {
    since: Instant,
    /// What was logged last, and when.
    logged: Option<(ClockVerdict, Instant)>,
}

/// What [`State::take_due`] says to log.
enum Said {
    Skewed(ClockStatus),
    Over(ClockStatus),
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
            *self = State {
                waits_for_servers: self.waits_for_servers || self.servers_asked_at.is_some(),
                // Whether it is over is for the next answers to say.
                alarm: self.alarm,
                ..State::default()
            };
        }
    }

    fn judged(&self, wall: SystemTime, is_store_kept: bool) -> Judged {
        Heard {
            machine: wall,
            store: self
                .known
                .map(|known| (known.earliest.offset_ms, known.latest.offset_ms)),
            is_store_kept,
            servers: &self.servers_ms,
        }
        .judge()
    }

    fn status(&self, judged: Judged, at: Instant) -> ClockStatus {
        let furthest = |offsets_ms: &mut dyn Iterator<Item = i64>| {
            let furthest_ms = offsets_ms.max_by_key(|offset_ms| offset_ms.unsigned_abs());
            furthest_ms.map(|offset_ms| offset_ms / 1000)
        };
        let of_store = |known: Known| [known.earliest.offset_ms, known.latest.offset_ms];
        ClockStatus {
            verdict: judged.verdict,
            store_ahead_secs: furthest(&mut self.known.into_iter().flat_map(of_store)),
            time_server_ahead_secs: furthest(&mut self.servers_ms.iter().copied()),
            lasting: self.alarm.map(|alarm| at.saturating_duration_since(alarm.since)),
        }
    }

    /// Takes note of whether the clocks differ, and says what to log of it, if it is time to.
    fn take_due(&mut self, judged: Judged, at: Instant) -> Option<Said> {
        let is_skewed = match judged.verdict {
            ClockVerdict::Unknown => return None,
            ClockVerdict::Right => false,
            _ => true,
        };
        if !is_skewed {
            let alarm = self.alarm.take()?;
            alarm.logged?;
            let lasting = Some(at.saturating_duration_since(alarm.since));
            let status = self.status(judged, at);
            return Some(Said::Over(ClockStatus { lasting, ..status }));
        }
        let alarm = self.alarm.get_or_insert(Alarm {
            since: at,
            logged: None,
        });
        let is_due = match alarm.logged {
            Some((verdict, logged_at)) => {
                verdict != judged.verdict || at.saturating_duration_since(logged_at) >= LOG_EVERY
            }
            // They may tell which one is wrong, but only something that needs the time asks them.
            None => !self.waits_for_servers || at.saturating_duration_since(alarm.since) >= LOG_EVERY,
        };
        if !is_due {
            return None;
        }
        alarm.logged = Some((judged.verdict, at));
        Some(Said::Skewed(self.status(judged, at)))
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
    pub(crate) fn new(is_store_kept: bool) -> Self {
        Readings {
            is_store_kept,
            ..Readings::default()
        }
    }

    fn judged(&self) -> Judged {
        let wall = SystemTime::now();
        let mut state = self.lock();
        state.forget_if_clock_was_set(wall, Instant::now());
        state.judged(wall, self.is_store_kept)
    }

    fn status(&self) -> ClockStatus {
        let judged = self.judged();
        self.lock().status(judged, Instant::now())
    }

    fn has_to_ask_servers(&self) -> bool {
        let state = self.lock();
        let every = match state.servers_ms.is_empty() {
            true => ASK_SILENT_SERVERS_EVERY,
            false => ASK_SERVERS_EVERY,
        };
        state.servers_asked_at.is_none_or(|at| at.elapsed() >= every)
    }

    /// Takes note of what the time servers say, all those that do. If none does, what they said before still goes: it is
    /// from this machine's clock, and that hasn't been set.
    fn servers_answered(&self, offsets_ms: Vec<i64>) {
        let mut state = self.lock();
        state.servers_asked_at = Some(Instant::now());
        state.waits_for_servers = false;
        if !offsets_ms.is_empty() {
            state.servers_ms = offsets_ms;
        }
        self.log(state);
    }

    fn log(&self, mut state: MutexGuard<'_, State>) {
        let judged = state.judged(SystemTime::now(), self.is_store_kept);
        let said = state.take_due(judged, Instant::now());
        // Whoever takes what is logged may ask for the time.
        drop(state);
        match said {
            Some(Said::Skewed(status)) => tracing::error!(
                target: "s3db::clock",
                verdict = ?status.verdict,
                store_ahead_secs = status.store_ahead_secs,
                time_server_ahead_secs = status.time_server_ahead_secs,
                lasting_secs = status.lasting.map(|lasting| lasting.as_secs()),
                "{status}"
            ),
            Some(Said::Over(status)) => tracing::warn!(
                target: "s3db::clock",
                lasted_secs = status.lasting.map(|lasting| lasting.as_secs()),
                "the clocks agree again: none is wrong any more"
            ),
            None => {}
        }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        // Nothing panics halfway through a change, and any state is one to go on from.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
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
        self.log(state);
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

/// The time to write in what `backend` stores: the right one, or the latest if nothing tells which that is. If the store
/// hasn't said its own and doesn't when asked, that of this machine: there is no other.
///
/// Not to be compared with a reading of [`clock::now_ms`], nor with one of its own from before to tell how long something
/// takes in this process: the store may have been heard for the first time in between.
pub(crate) async fn now(backend: &dyn Backend) -> SystemTime {
    let offset_ms = offset_to_write_ms(backend).await;
    shifted(SystemTime::now(), offset_ms)
}

/// How much later than this machine's clock what is written is.
async fn offset_to_write_ms(backend: &dyn Backend) -> i64 {
    match StoreClock::of(backend) {
        Some(clock) => clock.judged().await.to_write_ms,
        None => 0,
    }
}

/// See [`crate::clock_skew::status`].
pub(crate) fn status(backend: &dyn Backend) -> ClockStatus {
    StoreClock::of(backend).map_or(ClockStatus::UNKNOWN, |clock| clock.readings.status())
}

/// See [`crate::clock_skew::learn`].
pub(crate) async fn learn(backend: &dyn Backend) -> ClockStatus {
    if let Some(clock) = StoreClock::of(backend) {
        clock.learn().await;
    }
    status(backend)
}

/// The right time, if two that don't depend on each other say it.
pub(crate) async fn proven_now(backend: &dyn Backend) -> Option<SystemTime> {
    let offset_ms = StoreClock::of(backend)?.judged().await.proven_ms?;
    Some(shifted(SystemTime::now(), offset_ms))
}

/// Whether the clock of a store can be gone by, for telling when something was stored from what it says of that.
#[derive(Debug, Clone, Copy)]
pub(crate) struct StoreTrust {
    /// Two that don't depend on each other say the time it has now.
    pub(crate) is_right: bool,
    /// It is one whose clock is kept, and was right before too.
    pub(crate) is_kept: bool,
}

/// `None` if it has no clock to know of.
pub(crate) async fn store_trust(backend: &dyn Backend) -> Option<StoreTrust> {
    let clock = StoreClock::of(backend)?;
    Some(StoreTrust {
        is_right: clock.judged().await.is_store_proven,
        is_kept: clock.readings.is_store_kept,
    })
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
/// finishes. As [`now_ms`], but the earliest if the clocks don't agree on which is wrong.
pub(crate) async fn now_to_compare_ms(backend: &dyn Backend) -> u64 {
    let offset_ms = match StoreClock::of(backend) {
        Some(clock) => clock.judged().await.to_delete_ms,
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
    let judged = clock.judged().await;
    let offset_ms = clock.readings.known().map(|_| judged.to_delete_ms);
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
