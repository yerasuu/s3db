//! Writing to the log, sections 5.1 to 5.7 of `docs/s3db-commit-log.md`: one record at a time,
//! each with the transactions that were waiting, or with one change.
//!
//! It is done by a task, so that a caller who leaves doesn't take a request with them. The task
//! starts with the first ticket and ends when nobody waits, even with a record in doubt: that
//! one is left for the next.

use super::batch::{Batch, Resolved, validate_table_name};
use super::bin::{Digest, Id};
use super::error::{Unknown, not_stored, same_failure};
use super::log::Log;
use super::patience::{answered, is_definitive, pause};
use super::queue::{Queue, Size, Step};
use super::record::{Edit, Opened, Record, Txn, VERSION, is_remnant};
use super::state::Tail;
use super::ticket::{Ticket, Waiter, Work};
use super::{Options, Version};
use crate::backend::{Cas, is_permanent, is_unsent, never_deleted};
use crate::error::{ErrorKind, check, fail};
use anyhow::Result;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

const MAX_TABLES: usize = 4096;

pub(super) struct Committer {
    pub(super) log: Log,
    queue: Arc<Queue>,
}

/// A record on its way to its position.
pub(super) struct Proposal {
    key: String,
    /// Its position and its identifier.
    pub(super) name: Unknown,
    sealed: Vec<u8>,
    record: Record,
}

/// How a position ended for a [`Proposal`].
enum Fate {
    Won,
    /// It has a record with this one's identifier and other bytes, which is applied by now. What
    /// it says may not be what was asked for.
    Altered,
    /// It has the record of somebody else, which is applied by now.
    Lost,
    /// It has the record of somebody else, which can't be applied: nobody can write any more.
    Blocked(anyhow::Error),
    /// The store turned the only request down, or it wasn't sent. The position is free.
    NotSent(anyhow::Error),
    /// Asking again would end the same way.
    InDoubt(anyhow::Error),
    /// Nobody waits for it any more.
    Left,
}

/// Whom the end of a [`Proposal`] matters to.
#[derive(Default)]
struct Group {
    /// Those in the record: the ones with a transaction in the order of these, without their
    /// writes, or the one with the change.
    sent: Vec<Ticket>,
    /// Those with a condition that one of the others breaks. They can't be told until it is
    /// stored: it may end up nowhere, and they would look for it in vain.
    beaten: Vec<Ticket>,
}

/// What becomes of a transaction in the record that is being put together.
enum Verdict {
    Holds,
    /// One before it in the record breaks a condition.
    Beaten,
    /// The log does, up to where this handle knows it.
    Broken,
    Gone,
}

impl Committer {
    pub(super) fn new(log: Log, options: Options) -> Self {
        Committer {
            log,
            queue: Arc::new(Queue::new(options)),
        }
    }

    pub(super) async fn create_table(self: &Arc<Self>, name: &str, timeout: Duration) -> Result<()> {
        validate_table_name(name)?;
        let work = Work::CreateTable(name.to_string());
        self.submit(work, Size::default()).answer(timeout).await.map(drop)
    }

    pub(super) async fn commit(self: &Arc<Self>, batch: Batch, timeout: Duration) -> Result<Version> {
        batch.validate()?;
        let size = batch.size();
        self.submit(Work::Commit(batch), size).answer(timeout).await
    }

    pub(super) async fn settle(self: &Arc<Self>, unknown: Unknown, timeout: Duration) -> Result<bool> {
        let lsn = unknown.lsn();
        check!(InvalidInput, lsn > 0, "the first position of a log is 1");
        let cause = match tokio::time::timeout(timeout, self.find(unknown, timeout)).await {
            Ok(Ok(Some(is_stored))) => return Ok(is_stored),
            Ok(Ok(None)) => fail!(
                Corrupt,
                "the log ends before position {lsn}, and whoever wrote there had read up to it: it lost records, or it \
                 is that of another database"
            ),
            // Whatever its class, it is of the look, and says nothing of the record.
            Ok(Err(error)) => format!("{error:#}"),
            Err(_) => format!("no answer in {timeout:?}"),
        };
        Err(unknown.because(cause))
    }

    /// Whether the record is where it was sent to. `None` if the log doesn't get there.
    async fn find(self: &Arc<Self>, unknown: Unknown, timeout: Duration) -> Result<Option<bool>> {
        let (log, lsn) = (&self.log, unknown.lsn());
        loop {
            let followed = log.follow_to(lsn).await;
            // Also if that failed: whose record it is can be told without being able to apply it.
            if let Some(id) = log.id_at(lsn).await? {
                if followed.is_ok() && log.state.applied() < lsn {
                    // It has just got there. The handle is to know of what it says is stored.
                    continue;
                }
                return Ok(Some(id == unknown.id()));
            }
            followed?;
            if log.state.applied().checked_add(1) != Some(lsn) {
                return Ok(None);
            }
            // It may still arrive, unless something else takes the position.
            self.submit(Work::Close(lsn), Size::default()).answer(timeout).await?;
        }
    }

    fn submit(self: &Arc<Self>, work: Work, size: Size) -> Waiter {
        let (waiter, needs_task) = self.queue.submit(work, size);
        if needs_task {
            let turn = Turn {
                committer: Arc::clone(self),
                in_doubt: None,
                looked: 0,
                is_over: false,
            };
            tokio::spawn(turn.run());
        }
        waiter
    }

    fn is_awaited(&self, group: &Group) -> bool {
        let mut callers = group.sent.iter().chain(&group.beaten).map(|ticket| &ticket.caller);
        callers.any(|caller| !caller.is_gone()) || self.queue.is_awaited()
    }

    /// The change that `work` still needs after `tail`, if it is one. Looked at again after each
    /// lost position.
    fn change(work: &Work, tail: &Tail) -> Result<Option<Edit>> {
        match work {
            Work::Close(lsn) if tail.applied < *lsn => Ok(Some(Edit::Noop)),
            Work::CreateTable(name) if tail.tables.id(name).is_none() => {
                check!(
                    InvalidInput,
                    tail.tables.len() < MAX_TABLES,
                    "a database has {MAX_TABLES} tables at most"
                );
                Ok(Some(Edit::CreateTable { name: name.clone() }))
            }
            Work::Close(_) | Work::CreateTable(_) | Work::Commit(_) | Work::Write(_) => Ok(None),
        }
    }

    /// What becomes of each of `tickets`, in their order, in the record that goes by `name`. It
    /// stops short at the first one that has to look for the commits of others: those behind it
    /// can't overtake it. `looked` is as in [`Turn`].
    fn judge(&self, tickets: &[Ticket], name: Unknown, looked: u64) -> Vec<Verdict> {
        let resolved = tickets.iter().filter_map(|ticket| match &ticket.work {
            Work::Write(resolved) => Some((ticket, resolved)),
            Work::Commit(_) | Work::CreateTable(_) | Work::Close(_) => None,
        });
        let has_conditions = resolved.clone().any(|(_, resolved)| !resolved.conditions.is_empty());
        // Whether each row that the ones before write is there after them.
        let mut written = BTreeMap::new();
        let mut verdicts = Vec::with_capacity(tickets.len());
        for (ticket, Resolved { writes, conditions }) in resolved {
            let mut verdict = Verdict::Holds;
            for condition in conditions {
                let holds = match written.get(&(condition.table, condition.key.as_slice())) {
                    // The version it would have is of a commit that nobody has been told of.
                    Some(is_there) => condition.version.is_none() && !is_there,
                    None => {
                        let version = self.log.state.version(condition.table, &condition.key);
                        if version != condition.version {
                            verdict = Verdict::Broken;
                            break;
                        }
                        true
                    }
                };
                if !holds {
                    verdict = Verdict::Beaten;
                }
            }
            match verdict {
                Verdict::Broken if ticket.number >= looked => return verdicts,
                Verdict::Holds if !ticket.caller.sends(name) => verdict = Verdict::Gone,
                Verdict::Holds if has_conditions => {
                    let rows = writes.iter();
                    written.extend(rows.map(|write| ((write.table, write.key.0.as_slice()), write.value.is_some())));
                }
                Verdict::Holds | Verdict::Beaten | Verdict::Broken | Verdict::Gone => {}
            }
            verdicts.push(verdict);
        }
        verdicts
    }

    /// Sends `proposal` until its position is decided, for as long as anybody in `group` or in the
    /// queue waits. `is_sent` is whether an earlier request may have written it, or may still
    /// do it: then it is looked for first.
    async fn decide(&self, proposal: &Proposal, mut is_sent: bool, group: &Group) -> Fate {
        let Proposal { key, sealed, .. } = proposal;
        let backend = &self.log.backend;
        let mut is_looked_for = is_sent;
        let mut pauses = 0;
        loop {
            let mut refusal = None;
            if !is_looked_for {
                // A record leaves a remnant behind, never a deleted object.
                let create = never_deleted(backend.put_cas(key, sealed.clone(), None));
                match answered(create, sealed.len()).await {
                    Ok(Cas::Ok) => return Fate::Won,
                    Err(error) if !is_sent && (is_permanent(&error) || is_unsent(&error)) => {
                        return Fate::NotSent(error);
                    }
                    Err(error) if is_permanent(&error) => refusal = Some(error),
                    // A conflict too: a proxy may have sent it twice, and the first one won.
                    Ok(Cas::Conflict) | Err(_) => {}
                }
                is_sent = true;
            }
            is_looked_for = false;

            if !self.is_awaited(group) {
                return Fate::Left;
            }
            match answered(backend.get_uncached(key), 0).await {
                Ok((stored, Some(_))) => return self.recognize(proposal, &stored),
                Ok((_, None)) => {
                    if let Some(error) = refusal {
                        return Fate::InDoubt(error);
                    }
                }
                Err(error) if is_definitive(&error) => return Fate::InDoubt(error),
                // Not known to be free, so there is no point in writing yet.
                Err(_) => is_looked_for = true,
            }
            pause(pauses).await;
            pauses += 1;
            if !self.is_awaited(group) {
                return Fate::Left;
            }
        }
    }

    /// What it means for `proposal` that its position has what is `stored`.
    fn recognize(&self, proposal: &Proposal, stored: &[u8]) -> Fate {
        let Proposal { key, name, sealed, .. } = proposal;
        if stored == sealed.as_slice() {
            return Fate::Won;
        }
        if is_remnant(stored) {
            // It may be the remnant of this very record.
            let error = anyhow::anyhow!("the log was trimmed at {key}: use a newer version of s3db");
            return Fate::InDoubt(ErrorKind::Config.tag(error));
        }
        let opened = match Opened::new(key, stored, &self.log.cipher) {
            Ok(opened) => opened,
            Err(error) => return Fate::InDoubt(error),
        };
        // Also its own record, since the next one has the digest of what is stored.
        let applied = self.log.apply(key, &opened, name.lsn(), stored);
        match (opened.id() == name.id(), applied) {
            (true, Ok(())) => Fate::Altered,
            (true, Err(error)) => Fate::InDoubt(error),
            (false, Ok(())) => Fate::Lost,
            // The position is taken for good, so there is no doubt about this one.
            (false, Err(error)) => Fate::Blocked(error),
        }
    }
}

/// The task that commits. There is one at most.
struct Turn {
    committer: Arc<Committer>,
    /// Kept here while its requests are on their way, so that it outlives a runtime that is shut
    /// down halfway.
    in_doubt: Option<Proposal>,
    /// The state has every commit that was confirmed before the tickets under this number were
    /// asked for. Only to those can it be said that a table isn't there or a condition is broken:
    /// the handle doesn't follow the log on its own, and would say it forever.
    looked: u64,
    is_over: bool,
}

fn conflict() -> anyhow::Error {
    ErrorKind::Conflict.tag(anyhow::anyhow!(
        "nothing was written: a row that the batch has a condition on isn't as it requires"
    ))
}

/// Gives the same `error` to all of `tickets`.
fn fail_each(mut tickets: Vec<Ticket>, error: anyhow::Error) {
    let last = tickets.pop();
    for ticket in tickets {
        ticket.caller.answer(Err(same_failure(&error)));
    }
    if let Some(last) = last {
        last.caller.answer(Err(error));
    }
}

fn leave_unknown(tickets: Vec<Ticket>, name: Unknown, cause: impl std::fmt::Display) {
    for ticket in tickets {
        ticket.caller.answer(Err(name.because(&cause)));
    }
}

impl Turn {
    async fn run(mut self) {
        loop {
            let applied = self.committer.log.state.applied();
            match self.committer.queue.next(&mut self.in_doubt, applied) {
                // Those who asked for it have their answer.
                Step::Decide => self.decide(true, Group::default()).await,
                Step::Commits => self.commit().await,
                Step::Change(ticket) => self.change(ticket).await,
                Step::Over => {
                    self.is_over = true;
                    return;
                }
            }
        }
    }

    async fn change(&mut self, ticket: Ticket) {
        let tail = self.committer.log.state.tail();
        let edit = match Committer::change(&ticket.work, &tail) {
            Ok(Some(edit)) => edit,
            Ok(None) => {
                let lsn = tail.applied;
                return ticket.caller.answer(Ok(Version { lsn, index: 0 }));
            }
            Err(error) => return ticket.caller.answer(Err(error)),
        };
        let name = match Id::random() {
            Ok(id) => Unknown::of(tail.applied + 1, id),
            Err(error) => return ticket.caller.answer(Err(not_stored(error))),
        };
        if ticket.caller.sends(name) {
            let group = Group {
                sent: vec![ticket],
                beaten: Vec::new(),
            };
            self.send(&tail, name, Vec::new(), vec![edit], group).await;
        }
    }

    async fn commit(&mut self) {
        let committer = Arc::clone(&self.committer);
        let Committer { log, queue } = committer.as_ref();
        queue.fill().await;

        // Before looking at any row: a condition that holds in a later state than this one sends
        // the record to a position that is taken, and is looked at again. The other way round it
        // would pass over a commit.
        let tail = log.state.tail();
        let (mut tickets, behind) = self.resolve(queue.take(), &tail);
        let name = match Id::random() {
            Ok(id) => Unknown::of(tail.applied + 1, id),
            Err(error) => {
                queue.give_back(behind);
                return fail_each(tickets, not_stored(error));
            }
        };
        let verdicts = committer.judge(&tickets, name, self.looked);
        let behind = tickets.split_off(verdicts.len()).into_iter().chain(behind);
        let mut group = Group::default();
        let mut txns = Vec::with_capacity(tickets.len());
        for (mut ticket, verdict) in tickets.into_iter().zip(verdicts) {
            match verdict {
                Verdict::Holds => {
                    let writes = match &mut ticket.work {
                        Work::Write(resolved) => std::mem::take(&mut resolved.writes),
                        Work::Commit(_) | Work::CreateTable(_) | Work::Close(_) => continue,
                    };
                    txns.push(Txn {
                        key: None,
                        writes,
                        data: None,
                    });
                    group.sent.push(ticket);
                }
                Verdict::Beaten => group.beaten.push(ticket),
                Verdict::Broken => ticket.caller.answer(Err(conflict())),
                Verdict::Gone => {}
            }
        }
        if group.sent.is_empty() {
            self.look(behind).await;
        } else {
            queue.give_back(behind);
            self.send(&tail, name, txns, Vec::new(), group).await;
        }
    }

    /// Finds the tables of `tickets`. Also returns those from the first one on that has to look
    /// for its own in the commits of others.
    fn resolve(&self, tickets: Vec<Ticket>, tail: &Tail) -> (Vec<Ticket>, Vec<Ticket>) {
        let mut resolved = Vec::with_capacity(tickets.len());
        let mut tickets = tickets.into_iter();
        while let Some(mut ticket) = tickets.next() {
            if let Work::Commit(batch) = ticket.work {
                if ticket.number >= self.looked && !batch.has_its_tables_in(&tail.tables) {
                    ticket.work = Work::Commit(batch);
                    return (resolved, std::iter::once(ticket).chain(tickets).collect());
                }
                ticket.work = match batch.resolve(&tail.tables) {
                    Ok(batch) => Work::Write(batch),
                    Err(error) => {
                        ticket.caller.answer(Err(error));
                        continue;
                    }
                };
            }
            resolved.push(ticket);
        }
        (resolved, Vec::new())
    }

    /// Reads what others have committed, for the first of `tickets`, and for all that are waiting
    /// by now.
    async fn look(&mut self, tickets: impl Iterator<Item = Ticket>) {
        let mut tickets = tickets;
        let Some(mut first) = tickets.next() else { return };
        let Committer { log, queue } = self.committer.as_ref();
        let end = queue.end();
        let followed = tokio::select! {
            biased;
            followed = log.follow() => followed,
            // Whoever is next may not have to look.
            () = first.caller.gone() => return queue.give_back(tickets),
        };
        match followed {
            Ok(()) => {
                self.looked = end;
                queue.give_back(std::iter::once(first).chain(tickets));
            }
            Err(error) => {
                first.caller.answer(Err(not_stored(error)));
                queue.give_back(tickets);
            }
        }
    }

    /// Sends the record that goes by `name`, right after `tail`, and answers `group`.
    async fn send(&mut self, tail: &Tail, name: Unknown, txns: Vec<Txn>, edits: Vec<Edit>, group: Group) {
        let log = &self.committer.log;
        let record = Record {
            requires: VERSION,
            database: log.database,
            lsn: name.lsn(),
            // Of this position alone: at another one it would tell of a write that isn't there.
            id: name.id(),
            previous: tail.digest,
            txns,
            edits,
        };
        let key = log.root.log(name.lsn());
        match record.seal(&key, &log.cipher) {
            Ok(sealed) => {
                self.in_doubt = Some(Proposal {
                    key,
                    name,
                    sealed,
                    record,
                });
                self.decide(false, group).await;
            }
            Err(error) => {
                self.committer.queue.give_back(group.beaten);
                fail_each(group.sent, not_stored(error));
            }
        }
    }

    /// Decides the position of the record in doubt, which stays there if it can't, and answers
    /// `group` or gives it back to the queue.
    async fn decide(&mut self, is_sent: bool, group: Group) {
        let committer = Arc::clone(&self.committer);
        let Committer { log, queue } = committer.as_ref();
        let Some(proposal) = &self.in_doubt else { return };
        let name = proposal.name;
        let fate = committer.decide(proposal, is_sent, &group).await;
        let Group { mut sent, beaten } = group;

        if let Fate::Won = fate {
            let Some(Proposal {
                key, sealed, record, ..
            }) = self.in_doubt.take()
            else {
                return;
            };
            if let Err(error) = log.state.apply(&key, record, Digest::of(&sealed)) {
                // It is stored, so no error may say that it isn't.
                queue.give_back(beaten);
                return leave_unknown(sent, name, error);
            }
            for (index, ticket) in (0..).zip(sent) {
                let lsn = name.lsn();
                ticket.caller.answer(Ok(Version { lsn, index }));
            }
            for ticket in beaten {
                ticket.caller.answer(Err(conflict()));
            }
            return;
        }

        // Nothing of theirs was sent. First, so that what stops the queue reaches them too.
        queue.give_back(beaten);
        match fate {
            // Whoever is left in the group is only there because they left meanwhile.
            Fate::Won | Fate::Left => {}
            Fate::InDoubt(error) => {
                queue.fail_all(&error);
                leave_unknown(sent, name, error);
            }
            Fate::Altered => {
                self.in_doubt = None;
                leave_unknown(sent, name, "its record was altered, and may say something else");
            }
            Fate::NotSent(error) => {
                self.in_doubt = None;
                fail_each(sent, not_stored(error));
            }
            Fate::Blocked(error) => {
                self.in_doubt = None;
                queue.fail_all(&error);
                fail_each(sent, error);
            }
            Fate::Lost => {
                let txns = self.in_doubt.take().map(|proposal| proposal.record.txns);
                for (ticket, txn) in sent.iter_mut().zip(txns.into_iter().flatten()) {
                    if let Work::Write(resolved) = &mut ticket.work {
                        resolved.writes = txn.writes;
                    }
                }
                queue.give_back(sent);
            }
        }
    }
}

impl Drop for Turn {
    /// Its runtime was shut down, if it isn't over.
    fn drop(&mut self) {
        if !self.is_over {
            self.committer.queue.abandon(self.in_doubt.take());
        }
    }
}
