//! The commits of a handle that wait for a record, sections 4.8 and 5.1 of
//! `docs/s3db-commit-log.md`. Their order is that of the calls, whatever happens to them: one
//! that lost its position goes back to where it was.

use super::Options;
use super::committer::{Group, InDoubt};
use super::drive::{PATIENCE, Reachable};
use super::error::same_failure;
use super::state::Shared;
use super::ticket::{Held, Ticket, Waiter, Work, free_all};
use crate::error::ErrorKind;
use crate::pulse;
use std::collections::{BTreeMap, BTreeSet};
use std::ops::{AddAssign, SubAssign};
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;
use tokio::runtime;
use tokio::sync::Notify;
use tokio::sync::futures::Notified;

/// What a record is closed at. The first transaction goes in whatever its size.
const MAX_RECORD_BYTES: usize = 1024 * 1024;
const MAX_RECORD_TXNS: usize = 1000;
/// Of [`PATIENCE`], each time that the task is taken from a runtime. Otherwise some that are late by turns would
/// take it from each other for good, each starting again what the other had halfway. It is 2 s at most: the one
/// that has it last may really have stopped.
const MAX_DOUBLINGS: u32 = 3;

pub(super) struct Queue {
    options: Options,
    state: Arc<Shared>,
    inner: Mutex<Inner>,
    /// There may be more for the record that is being filled.
    arrived: Notify,
    /// Nobody serves the queue any more, and there are some who wait.
    vacated: Notify,
}

#[derive(Default)]
struct Inner {
    /// By the order they were asked for in.
    tickets: BTreeMap<u64, Ticket>,
    /// Which of them are changes.
    changes: BTreeSet<u64>,
    next: u64,
    /// The tickets from this number on wait for room, and those before it have it.
    admitted: u64,
    /// Of those with room.
    waiting: Load,
    /// Of those the task has taken out.
    in_flight: Load,
    /// While no task has it. No other record is proposed until its position is decided.
    in_doubt: Option<InDoubt>,
    /// The task that serves the queue. Whoever sets this starts it.
    post: Option<Post>,
    posts: u64,
    /// The runtime that dropped the last task halfway, until there is another one. Only being shut down makes it
    /// do that.
    shut_down: Option<runtime::Id>,
    /// How many times it was taken from a runtime since a position was last decided.
    taken: u32,
    /// Those of the tickets, wherever they are.
    waiters: usize,
    /// What the task had of callers who left when they did, with others still waiting.
    held: Vec<Held>,
    /// Whether [`Queue::look`](crate::pulse::Watched::look) is called every so often, for as long as there is something in `held`.
    is_watched: bool,
}

/// The place of the task that serves the queue. There is one at most: the work of the one before is over, or
/// was taken from it, by the time that another one gets it.
#[derive(Clone)]
pub(super) struct Post {
    pub(super) number: u64,
    pub(super) work: Arc<Reachable<()>>,
    runtime: runtime::Id,
    /// Whether anybody of that runtime has waited since the task got it.
    had_own: bool,
    /// Whether a record of the task may be on its way.
    is_sending: bool,
    /// Whether its work was taken for want of anybody who waits, and not because its runtime stopped.
    is_unwanted: bool,
}

/// What there is to do about the task for one who waits.
pub(super) enum Watched {
    /// To drop what it was left at, if it wasn't yet, which puts in the queue all that it had. And then to start
    /// one in this place.
    Relieved(Post, Option<Left>),
    /// To look again after so long, or once the queue is [vacated](Queue::vacated).
    Waits(Duration),
    /// Nothing. The runtime of the caller was shut down, so it can't start any and may not even wait.
    ShutDown,
}

/// What the task before was left at.
pub(super) type Left = Pin<Box<dyn Future<Output = ()> + Send>>;

#[derive(Default, Clone, Copy)]
struct Load {
    commits: usize,
    bytes: usize,
}

impl Load {
    fn of(ticket: &Ticket) -> Self {
        Load {
            commits: 1,
            bytes: ticket.size.held,
        }
    }
}

impl<'a> FromIterator<&'a Ticket> for Load {
    fn from_iter<I: IntoIterator<Item = &'a Ticket>>(tickets: I) -> Self {
        tickets.into_iter().fold(Load::default(), |mut sum, ticket| {
            sum += Load::of(ticket);
            sum
        })
    }
}

impl AddAssign for Load {
    fn add_assign(&mut self, other: Self) {
        self.commits += other.commits;
        self.bytes += other.bytes;
    }
}

impl SubAssign for Load {
    fn sub_assign(&mut self, other: Self) {
        self.commits -= other.commits;
        self.bytes -= other.bytes;
    }
}

/// How much a commit takes up.
#[derive(Default, Clone, Copy)]
pub(super) struct Size {
    /// Keys and values, those of its conditions included.
    pub(super) held: usize,
    /// In a record, at most.
    pub(super) stored: usize,
    /// In the memory of every handle once it is stored, until its rows are flushed. More or less.
    pub(super) unflushed: usize,
}

/// Why a caller left without having been served.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Lack {
    /// The queue was full.
    Queue,
    /// There are too many rows that aren't flushed.
    Memory,
}

/// What the task does next.
pub(super) enum Step {
    /// Find out about the record in doubt, which may have callers from a task before.
    Decide,
    /// The first one is a commit.
    Commits,
    Change(Ticket),
    /// The rows of the first commit don't fit in memory with those that aren't flushed, and there is no change to
    /// go on with.
    Full,
    /// Nobody waits.
    Over,
    /// Nobody waits in the runtime of the task, so one of those who do in another starts the next one.
    Leave,
}

impl Inner {
    fn insert(&mut self, ticket: Ticket) {
        if ticket.work.is_change() {
            self.changes.insert(ticket.number);
        }
        self.tickets.insert(ticket.number, ticket);
    }

    fn remove(&mut self, number: u64) -> Option<Ticket> {
        let ticket = self.tickets.remove(&number)?;
        self.changes.remove(&number);
        if number < self.admitted {
            self.waiting -= Load::of(&ticket);
        }
        Some(ticket)
    }

    /// Gives room to those who wait for it, in their order.
    fn admit(&mut self, options: &Options) {
        while let Some((&number, ticket)) = self.tickets.range(self.admitted..).next() {
            let load = Load::of(ticket);
            let commits = self.waiting.commits + self.in_flight.commits;
            let bytes = self.waiting.bytes + self.in_flight.bytes;
            let has_room =
                commits < options.max_queued_commits && load.bytes <= options.max_queued_bytes.saturating_sub(bytes);
            if !has_room {
                return;
            }
            self.waiting += load;
            self.admitted = number + 1;
        }
    }

    fn take(&mut self, count: usize) -> Vec<Ticket> {
        let mut taken = Vec::with_capacity(count);
        while taken.len() < count
            && let Some((&number, _)) = self.tickets.first_key_value()
        {
            taken.extend(self.take_one(number));
        }
        taken
    }

    fn take_one(&mut self, number: u64) -> Option<Ticket> {
        let ticket = self.remove(number)?;
        self.in_flight += Load::of(&ticket);
        Some(ticket)
    }

    /// Whether the first one is a commit whose rows take up more than `room`, so that nothing but a change can be
    /// served.
    fn is_held_up(&self, room: usize) -> bool {
        let first = self.tickets.range(..self.admitted).next();
        first.is_some_and(|(_, first)| !first.work.is_change() && first.size.unflushed > room)
    }

    /// How many of the first ones go in the next record, and whether that is all there can be. Their rows take up
    /// `room` at most.
    fn group(&self, room: usize) -> (usize, bool) {
        let (mut count, mut bytes, mut unflushed) = (0, 0, 0);
        for ticket in self.tickets.range(..self.admitted).map(|(_, ticket)| ticket) {
            if ticket.work.is_change() || (count > 0 && bytes + ticket.size.stored > MAX_RECORD_BYTES) {
                return (count, true);
            }
            unflushed += ticket.size.unflushed;
            if unflushed > room {
                return (count, true);
            }
            bytes += ticket.size.stored;
            count += 1;
            if bytes >= MAX_RECORD_BYTES || count == MAX_RECORD_TXNS {
                return (count, true);
            }
        }
        // With somebody waiting for room, nobody else gets in.
        (count, self.tickets.len() > count)
    }

    /// A place for a task of `runtime`, instead of the one there was.
    fn new_post(&mut self, runtime: runtime::Id) -> Post {
        self.posts += 1;
        self.shut_down = None;
        let post = Post {
            number: self.posts,
            work: Arc::new(Reachable::new(PATIENCE * 2_u32.pow(self.taken.min(MAX_DOUBLINGS)))),
            runtime,
            had_own: false,
            is_sending: false,
            is_unwanted: false,
        };
        self.post = Some(post.clone());
        post
    }

    /// Those of `tickets` whose callers left.
    fn give_back(&mut self, tickets: impl IntoIterator<Item = Ticket>) -> Vec<Ticket> {
        let mut gone = Vec::new();
        for mut ticket in tickets {
            // Under the lock, so that one who leaves now finds it here.
            if ticket.waits_again() {
                self.in_flight -= Load::of(&ticket);
                // A change may have been served before it had room in the queue.
                if ticket.number < self.admitted {
                    self.waiting += Load::of(&ticket);
                }
                self.insert(ticket);
            } else {
                gone.push(ticket);
            }
        }
        gone
    }

    /// Whether the task is to go to a runtime of those who wait, `held` being the ones who aren't here. Nobody may
    /// drive its own any more once all of that one have their answer, and the others would only find out later.
    fn is_to_leave<'a>(&mut self, mut held: impl Iterator<Item = &'a Ticket>) -> bool {
        let Some(post) = &mut self.post else { return false };
        let mut is_uploading = false;
        let mut is_own = |ticket: &Ticket| {
            is_uploading |= ticket.work.is_uploading();
            ticket.runtime == post.runtime && !ticket.caller.is_gone()
        };
        if self.tickets.values().any(&mut is_own) || held.any(&mut is_own) {
            post.had_own = true;
            return false;
        }
        // Without having had any it was started by a caller who moved from another runtime, and who would only
        // start it again. As it is, there is an answer for each time that it leaves.
        //
        // The uploads are of its runtime too, and would have to start again.
        post.had_own && !is_uploading
    }

    /// The callers of the record in doubt, once all have left with no task to notice: their rows would take up
    /// memory until the next call.
    fn forget_group(&mut self) -> Option<Group> {
        let in_doubt = self.in_doubt.as_mut().filter(|_| self.post.is_none())?;
        let is_over = in_doubt.group.tickets().all(|ticket| ticket.caller.is_gone());
        is_over.then(|| std::mem::take(&mut in_doubt.group))
    }

    fn clear(&mut self) -> BTreeMap<u64, Ticket> {
        self.waiting = Load::default();
        self.changes.clear();
        std::mem::take(&mut self.tickets)
    }
}

/// Those of callers who left, all of whom may have done so at once.
fn free_tickets(gone: Vec<Ticket>) {
    free_all(gone.into_iter().map(|ticket| ticket.work).collect());
}

impl Queue {
    pub(super) fn new(options: Options, state: Arc<Shared>) -> Self {
        Queue {
            options,
            state,
            inner: Mutex::default(),
            arrived: Notify::new(),
            vacated: Notify::new(),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        // Nothing panics halfway through a change of it.
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// How much memory there is left for rows that aren't flushed.
    ///
    /// Whoever sends a record has to ask for it with the end of the log already known. The record only gets its
    /// position if that was all of the log, whoever wrote the rest. So the rows that nobody has flushed never
    /// take up more than the greatest limit of those who write, also in a handle that only reads.
    fn room(&self) -> usize {
        let limit = self.options.max_unflushed_bytes;
        limit.saturating_sub(self.state.unflushed_bytes())
    }

    /// Puts `work` behind all the others. Also returns the place of the task that has to be started for it in
    /// `here`, if there is none.
    pub(super) fn submit(self: &Arc<Self>, work: Work, size: Size, here: runtime::Id) -> (Waiter, Option<Post>) {
        let mut inner = self.lock();
        let number = inner.next;
        inner.next += 1;
        inner.waiters += 1;
        let (ticket, waiter) = Ticket::new(number, work, size, here, self);
        inner.insert(ticket);
        inner.admit(&self.options);
        self.arrived.notify_one();
        let post = inner.post.is_none().then(|| inner.new_post(here));
        (waiter, post)
    }

    /// Relieves the task that serves the queue if its runtime doesn't run it any more, or there is none left.
    ///
    /// Not if it is of `here`, the runtime of the caller, which is running: another one would fare no better.
    pub(super) fn relieve(&self, here: runtime::Id) -> Watched {
        let mut inner = self.lock();
        let Some(post) = &inner.post else {
            let has_group = inner
                .in_doubt
                .as_ref()
                .is_some_and(|in_doubt| !in_doubt.group.is_empty());
            if inner.tickets.is_empty() && !has_group {
                return Watched::Waits(PATIENCE);
            }
            if inner.shut_down == Some(here) {
                return Watched::ShutDown;
            }
            return Watched::Relieved(inner.new_post(here), None);
        };
        if post.runtime == here {
            return Watched::Waits(PATIENCE);
        }
        // With the queue locked, so that it can't be over, and somebody else at it, by the time that it is
        // taken. The task locks them the other way round, but this doesn't wait for it.
        match post.work.take_if_stopped() {
            Ok(left) => {
                inner.taken = inner.taken.saturating_add(1);
                Watched::Relieved(inner.new_post(here), Some(left))
            }
            Err(wait) => Watched::Waits(wait),
        }
    }

    /// A position was decided, so whoever has the task gets somewhere with it.
    pub(super) fn decided(&self) {
        let mut inner = self.lock();
        if std::mem::take(&mut inner.taken) > 0
            && let Some(post) = &inner.post
        {
            post.work.set_patience(PATIENCE);
        }
    }

    /// Comes when the queue is left with some who wait and without a task. One has to be asking for it by the
    /// time that it looks with [`Self::relieve`], or it may come in between.
    pub(super) fn vacated(&self) -> Notified<'_> {
        self.vacated.notified()
    }

    /// Forgets the ticket of a caller who left. Returns what it was still waiting for, if it was room.
    pub(super) fn leave(&self, number: u64) -> Option<Lack> {
        let mut inner = self.lock();
        let group = inner.forget_group();
        let is_held_up = inner.is_held_up(self.room());
        let Some(ticket) = inner.remove(number) else {
            drop(inner);
            drop(group);
            return None;
        };
        let lack = if is_held_up && !ticket.work.is_change() {
            Some(Lack::Memory)
        } else {
            (number >= inner.admitted).then_some(Lack::Queue)
        };
        inner.admit(&self.options);
        // Somebody may have got in.
        self.arrived.notify_one();
        drop(inner);
        // Only now, as its upload may be dropped with it.
        drop((ticket, group));
        lack
    }

    /// A caller is gone, with an answer or without one.
    ///
    /// If it was the last one, nobody may ever drive the runtime of the task again, which would keep the rows of all
    /// of them in memory. So what it was doing is dropped here, unless it is sending: a request on its way is to
    /// end, and those who left it took their rows along. Nor if it is being polled right now, which is how it
    /// notices by itself.
    ///
    /// With others left it may be them that the runtime is of, and then they don't notice either. So if there is something
    /// `held` of the one who is gone, a thread sees to it that it doesn't stay.
    pub(super) fn has_one_less(self: &Arc<Self>, held: Option<Held>) {
        let mut inner = self.lock();
        inner.waiters -= 1;
        if inner.waiters > 0 {
            // Of one that is being sent there is nothing but what was lent, and that is gone.
            if let Some(held) = held.filter(|_| inner.post.as_ref().is_some_and(|post| !post.is_sending)) {
                inner.held.push(held);
                if !std::mem::replace(&mut inner.is_watched, true) {
                    drop(inner);
                    if !pulse::watch(Arc::clone(self) as Arc<dyn pulse::Watched>) {
                        // The next one to leave tries again.
                        self.lock().is_watched = false;
                    }
                }
            }
            return;
        }
        let post = inner.post.as_mut().filter(|post| !post.is_sending);
        let work = post.and_then(|post| {
            let work = post.work.take()?;
            // It keeps the place until all that it had is back here. Whoever comes meanwhile is told then.
            post.is_unwanted = true;
            Some(work)
        });
        drop(inner);
        drop(work);
    }

    /// Whether a record of the task may be on its way from now on.
    pub(super) fn sends(&self, is_sending: bool) {
        if let Some(post) = &mut self.lock().post {
            post.is_sending = is_sending;
        }
    }

    /// Whether the task leaves its runtime once `held` are back here, of whom it was about to send some.
    pub(super) fn is_to_leave<'a>(&self, held: impl Iterator<Item = &'a Ticket>) -> bool {
        self.lock().is_to_leave(held)
    }

    /// Whether the task has more to do, in its own runtime.
    pub(super) fn goes_on(&self) -> bool {
        let mut inner = self.lock();
        !inner.tickets.is_empty() && !inner.is_to_leave(std::iter::empty())
    }

    /// Whether nothing can be done until there is more memory for rows, or somebody comes or leaves.
    pub(super) fn is_stuck(&self) -> bool {
        let mut inner = self.lock();
        inner.is_held_up(self.room()) && inner.changes.is_empty() && !inner.is_to_leave(std::iter::empty())
    }

    /// Comes when there is a new ticket, or one less.
    pub(super) async fn changed(&self) {
        self.arrived.notified().await;
    }

    pub(super) fn is_awaited(&self) -> bool {
        !self.lock().tickets.is_empty()
    }

    /// The number that the next ticket gets.
    pub(super) fn end(&self) -> u64 {
        self.lock().next
    }

    /// For the task, which has none of the tickets by now but those of `in_doubt`. That one is left here if
    /// nobody waits, and fetched otherwise. `applied` is up to where the log is known.
    pub(super) fn next(&self, in_doubt: &mut Option<InDoubt>, applied: u64) -> Step {
        let mut inner = self.lock();
        *in_doubt = in_doubt.take().or(inner.in_doubt.take());
        // If somebody has read it in its position, or another one. Its callers have to be told which.
        in_doubt.take_if(|in_doubt| in_doubt.group.is_empty() && in_doubt.proposal.name.lsn() <= applied);
        let group = in_doubt.iter().flat_map(|in_doubt| in_doubt.group.tickets());
        inner.in_flight = group.collect();
        inner.admit(&self.options);
        if inner.tickets.is_empty() && in_doubt.as_ref().is_none_or(|in_doubt| in_doubt.group.is_empty()) {
            // Under the same lock, or a ticket could come in between and nobody would serve it.
            inner.post = None;
            inner.in_doubt = in_doubt.take();
            return Step::Over;
        }
        let group = in_doubt.iter().flat_map(|in_doubt| in_doubt.group.tickets());
        if inner.is_to_leave(group) {
            inner.post = None;
            inner.in_doubt = in_doubt.take();
            drop(inner);
            self.vacated.notify_waiters();
            return Step::Leave;
        }
        if in_doubt.is_some() {
            return Step::Decide;
        }
        // The changes overtake the commits that are held up. A flush is what they wait for, and any other adds no
        // rows.
        let next = match inner.is_held_up(self.room()) {
            true => inner.changes.first().copied(),
            false if inner.group(usize::MAX).0 > 0 => return Step::Commits,
            false => inner.tickets.first_key_value().map(|(&number, _)| number),
        };
        next.and_then(|number| inner.take_one(number))
            .map_or(Step::Full, Step::Change)
    }

    /// Waits until the next record is full, or its first commit has waited for long enough.
    pub(super) async fn fill(&self) {
        loop {
            let since = {
                let inner = self.lock();
                match inner.tickets.first_key_value() {
                    Some((_, first)) if !inner.group(self.room()).1 => first.since,
                    _ => return,
                }
            };
            let left = self.options.batch_wait.saturating_sub(since.elapsed());
            if left.is_zero() || tokio::time::timeout(left, self.arrived.notified()).await.is_err() {
                return;
            }
        }
    }

    /// The commits that go in the next record. None if those that were there left, or are held up by now.
    pub(super) fn take(&self) -> Vec<Ticket> {
        let mut inner = self.lock();
        let (count, _) = inner.group(self.room());
        inner.take(count)
    }

    /// Puts tickets that were taken back where they were, except for the callers who left: they
    /// may have been told that it can be in the position it was sent to and nowhere else.
    pub(super) fn give_back(&self, tickets: impl IntoIterator<Item = Ticket>) {
        let gone = self.lock().give_back(tickets);
        // Once it is unlocked.
        free_tickets(gone);
    }

    /// Gives `error` to everybody who is here, none of which was sent.
    pub(super) fn fail_all(&self, error: &anyhow::Error) {
        let waiting = self.lock().clear();
        let kind = match ErrorKind::of(error) {
            kind @ (ErrorKind::Config | ErrorKind::Corrupt) => kind,
            _ => ErrorKind::Refused,
        };
        let mut works = Vec::with_capacity(waiting.len());
        for ticket in waiting.into_values() {
            let failure = kind.context(same_failure(error), "nothing was written");
            ticket.caller.answer(Err(failure));
            works.push(ticket.work);
        }
        free_all(works);
    }

    /// The task with the place `number` is gone halfway, with `in_doubt` and `tickets`.
    ///
    /// Another one finds all of it here. It is started by whoever took the work from this one. Or, if its
    /// runtime was shut down, by the first to notice of those who wait in another, or by the next one to come.
    pub(super) fn abandon(&self, number: u64, in_doubt: Option<InDoubt>, tickets: impl Iterator<Item = Ticket>) {
        let mut inner = self.lock();
        inner.in_doubt = in_doubt.or(inner.in_doubt.take());
        let own = inner.post.take_if(|post| post.number == number);
        if own.as_ref().is_some_and(|post| post.work.has_panicked()) {
            return Self::fail(inner);
        }
        if let Some(own) = own.as_ref().filter(|own| !own.is_unwanted) {
            inner.shut_down = Some(own.runtime);
        }
        let gone = inner.give_back(tickets);
        // They are tasks of the runtime that stopped, and wouldn't end either.
        let Inner { tickets, in_doubt, .. } = &mut *inner;
        let beaten = in_doubt.iter_mut().flat_map(|in_doubt| &mut in_doubt.group.beaten);
        let stopped = tickets.values_mut().chain(beaten);
        let uploads: Vec<_> = stopped.filter_map(|ticket| ticket.work.stop_upload()).collect();
        let group = inner.forget_group();
        drop(inner);
        if own.is_some() {
            // All of them, as nobody may be driving the first one either.
            self.vacated.notify_waiters();
        }
        drop((uploads, group));
        free_tickets(gone);
    }

    /// Everybody here finds out that there will be no answer. The next one to come starts another task.
    fn fail(mut inner: MutexGuard<'_, Inner>) {
        inner.in_flight = Load::default();
        let group = inner
            .in_doubt
            .as_mut()
            .map(|in_doubt| std::mem::take(&mut in_doubt.group));
        let waiting = inner.clear();
        drop(inner);
        drop((waiting, group));
    }
}

impl pulse::Watched for Queue {
    /// Drops what the task was doing if its runtime doesn't go on with it and it has something of callers who left.
    /// Another task goes on with the rest, once one of those who wait is polled.
    fn look(&self) -> bool {
        let mut inner = self.lock();
        inner.held.retain(|held| !held.is_freed());
        let is_held = !inner.held.is_empty();
        let post = inner.post.as_mut();
        // One that is sending has given up all it had of them.
        let post = post.filter(|post| is_held && !post.is_sending && !post.is_unwanted);
        let mut stopped = None;
        if let Some(post) = post {
            let Ok(work) = post.work.take_if_stopped() else {
                return true;
            };
            // As in `has_one_less`.
            post.is_unwanted = true;
            stopped = Some(work);
            inner.taken = inner.taken.saturating_add(1);
        }
        inner.held.clear();
        inner.is_watched = false;
        drop(inner);
        drop(stopped);
        false
    }
}
