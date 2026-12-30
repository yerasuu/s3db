//! The commits of a handle that wait for a record, sections 4.8 and 5.1 of
//! `docs/s3db-commit-log.md`. Their order is that of the calls, whatever happens to them: one
//! that lost its position goes back to where it was.

use super::Options;
use super::committer::{Group, InDoubt};
use super::drive::{PATIENCE, Reachable};
use super::error::same_failure;
use super::ticket::{Ticket, Waiter, Work};
use crate::error::ErrorKind;
use std::collections::BTreeMap;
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
}

/// What the task does next.
pub(super) enum Step {
    /// Find out about the record in doubt, which may have callers from a task before.
    Decide,
    /// The first one is a commit.
    Commits,
    Change(Ticket),
    /// Nobody waits.
    Over,
    /// Nobody waits in the runtime of the task, so one of those who do in another starts the next one.
    Leave,
}

impl Inner {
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
        let taken: Vec<_> = std::iter::from_fn(|| self.tickets.pop_first())
            .map(|(_, ticket)| ticket)
            .take(count)
            .collect();
        for ticket in &taken {
            self.waiting -= Load::of(ticket);
            self.in_flight += Load::of(ticket);
        }
        taken
    }

    /// How many of the first ones go in the next record, and whether that is all there can be.
    fn group(&self) -> (usize, bool) {
        let (mut count, mut bytes) = (0, 0);
        for ticket in self.tickets.range(..self.admitted).map(|(_, ticket)| ticket) {
            if ticket.work.is_change() || (count > 0 && bytes + ticket.size.stored > MAX_RECORD_BYTES) {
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
        };
        self.post = Some(post.clone());
        post
    }

    /// Those of `tickets` whose callers left.
    fn give_back(&mut self, tickets: impl IntoIterator<Item = Ticket>) -> Vec<Ticket> {
        let mut gone = Vec::new();
        for ticket in tickets {
            // Under the lock, so that one who leaves now finds it here.
            if ticket.caller.waits_again() {
                self.waiting += Load::of(&ticket);
                self.in_flight -= Load::of(&ticket);
                self.tickets.insert(ticket.number, ticket);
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
        std::mem::take(&mut self.tickets)
    }
}

impl Queue {
    pub(super) fn new(options: Options) -> Self {
        Queue {
            options,
            inner: Mutex::default(),
            arrived: Notify::new(),
            vacated: Notify::new(),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        // Nothing panics halfway through a change of it.
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Puts `work` behind all the others. Also returns the place of the task that has to be started for it in
    /// `here`, if there is none.
    pub(super) fn submit(self: &Arc<Self>, work: Work, size: Size, here: runtime::Id) -> (Waiter, Option<Post>) {
        let mut inner = self.lock();
        let number = inner.next;
        inner.next += 1;
        let (ticket, waiter) = Ticket::new(number, work, size, here, self);
        inner.tickets.insert(number, ticket);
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

    /// Forgets the ticket of a caller who left. `true` if it was still waiting for room.
    pub(super) fn leave(&self, number: u64) -> bool {
        let mut inner = self.lock();
        let group = inner.forget_group();
        let Some(ticket) = inner.tickets.remove(&number) else {
            drop(inner);
            drop(group);
            return false;
        };
        let had_room = number < inner.admitted;
        if had_room {
            inner.waiting -= Load::of(&ticket);
        }
        inner.admit(&self.options);
        // Somebody may have got in.
        self.arrived.notify_one();
        drop(inner);
        // Only now, as its upload may be dropped with it.
        drop((ticket, group));
        !had_room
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
        if inner.group().0 > 0 {
            return Step::Commits;
        }
        inner.take(1).pop().map_or(Step::Over, Step::Change)
    }

    /// Waits until the next record is full, or its first commit has waited for long enough.
    pub(super) async fn fill(&self) {
        loop {
            let since = {
                let inner = self.lock();
                match inner.tickets.first_key_value() {
                    Some((_, first)) if !inner.group().1 => first.since,
                    _ => return,
                }
            };
            let left = self.options.batch_wait.saturating_sub(since.elapsed());
            if left.is_zero() || tokio::time::timeout(left, self.arrived.notified()).await.is_err() {
                return;
            }
        }
    }

    /// The commits that go in the next record. None if those that were there left.
    pub(super) fn take(&self) -> Vec<Ticket> {
        let mut inner = self.lock();
        let (count, _) = inner.group();
        inner.take(count)
    }

    /// Puts tickets that were taken back where they were, except for the callers who left: they
    /// may have been told that it can be in the position it was sent to and nowhere else.
    pub(super) fn give_back(&self, tickets: impl IntoIterator<Item = Ticket>) {
        // Dropped once it is unlocked.
        let _gone = self.lock().give_back(tickets);
    }

    /// Gives `error` to everybody who is here, none of which was sent.
    pub(super) fn fail_all(&self, error: &anyhow::Error) {
        let waiting = self.lock().clear();
        let kind = match ErrorKind::of(error) {
            kind @ (ErrorKind::Config | ErrorKind::Corrupt) => kind,
            _ => ErrorKind::Refused,
        };
        for ticket in waiting.into_values() {
            let failure = kind.context(same_failure(error), "nothing was written");
            ticket.caller.answer(Err(failure));
        }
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
        inner.shut_down = own.as_ref().map(|post| post.runtime).or(inner.shut_down);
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
        drop((gone, uploads, group));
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
