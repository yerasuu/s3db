//! The commits of a handle that wait for a record, sections 4.8 and 5.1 of
//! `docs/s3db-commit-log.md`. Their order is that of the calls, whatever happens to them: one
//! that lost its position goes back to where it was.

use super::Options;
use super::committer::Proposal;
use super::error::same_failure;
use super::ticket::{Ticket, Waiter, Work};
use crate::error::ErrorKind;
use std::collections::BTreeMap;
use std::ops::{AddAssign, SubAssign};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use tokio::sync::Notify;

/// What a record is closed at. The first transaction goes in whatever its size.
const MAX_RECORD_BYTES: usize = 1024 * 1024;
const MAX_RECORD_TXNS: usize = 1000;

pub(super) struct Queue {
    options: Options,
    inner: Mutex<Inner>,
    /// There may be more for the record that is being filled.
    arrived: Notify,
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
    /// While no task runs. No other record is proposed until its position is decided.
    in_doubt: Option<Proposal>,
    is_served: bool,
}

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
    /// Find out about the record in doubt.
    Decide,
    /// The first one is a commit.
    Commits,
    Change(Ticket),
    /// Nobody waits.
    Over,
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
            let is_change = matches!(ticket.work, Work::CreateTable(_) | Work::Close(_));
            if is_change || (count > 0 && bytes + ticket.size.stored > MAX_RECORD_BYTES) {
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
        }
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        // Nothing panics halfway through a change of it.
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Puts `work` behind all the others. Also returns whether a task has to be started for it.
    pub(super) fn submit(self: &Arc<Self>, work: Work, size: Size) -> (Waiter, bool) {
        let mut inner = self.lock();
        let number = inner.next;
        inner.next += 1;
        let (ticket, waiter) = Ticket::new(number, work, size, self);
        inner.tickets.insert(number, ticket);
        inner.admit(&self.options);
        self.arrived.notify_one();
        (waiter, !std::mem::replace(&mut inner.is_served, true))
    }

    /// Forgets the ticket of a caller who left. `true` if it was still waiting for room.
    pub(super) fn leave(&self, number: u64) -> bool {
        let mut inner = self.lock();
        let Some(ticket) = inner.tickets.remove(&number) else {
            return false;
        };
        let had_room = number < inner.admitted;
        if had_room {
            inner.waiting -= Load::of(&ticket);
        }
        inner.admit(&self.options);
        // Somebody may have got in.
        self.arrived.notify_one();
        !had_room
    }

    pub(super) fn is_awaited(&self) -> bool {
        !self.lock().tickets.is_empty()
    }

    /// The number that the next ticket gets.
    pub(super) fn end(&self) -> u64 {
        self.lock().next
    }

    /// For the task, which has none of the tickets by now. `in_doubt` is left here if nobody
    /// waits, and fetched otherwise. `applied` is up to where the log is known.
    pub(super) fn next(&self, in_doubt: &mut Option<Proposal>, applied: u64) -> Step {
        let mut inner = self.lock();
        inner.in_flight = Load::default();
        inner.admit(&self.options);
        *in_doubt = in_doubt.take().or(inner.in_doubt.take());
        if inner.tickets.is_empty() {
            // Under the same lock, or a ticket could come in between and nobody would serve it.
            inner.is_served = false;
            inner.in_doubt = in_doubt.take();
            return Step::Over;
        }
        // Unless somebody has read it in its position, or another one.
        in_doubt.take_if(|proposal| proposal.name.lsn() <= applied);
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
        let mut inner = self.lock();
        for ticket in tickets {
            // Under the lock, so that one who leaves now finds it here.
            if ticket.caller.waits_again() {
                inner.waiting += Load::of(&ticket);
                inner.in_flight -= Load::of(&ticket);
                inner.tickets.insert(ticket.number, ticket);
            }
        }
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

    /// The task is gone halfway. Those who are here can't wait for it, and the next one to come
    /// starts another.
    pub(super) fn abandon(&self, in_doubt: Option<Proposal>) {
        let mut inner = self.lock();
        inner.is_served = false;
        inner.in_flight = Load::default();
        inner.in_doubt = in_doubt.or(inner.in_doubt.take());
        let waiting = inner.clear();
        drop(inner);
        drop(waiting);
    }
}
