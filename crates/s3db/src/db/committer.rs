//! Writing to the log, sections 5.1 to 5.7 of `docs/s3db-commit-log.md`: one record at a time,
//! each with one transaction or one change.
//!
//! It is done by a task, so that a caller who leaves doesn't take a request with them. The task
//! starts with the first ticket and ends when nobody waits, even with a record in doubt: that
//! one is left for the next.

use super::Version;
use super::batch::{Batch, validate_table_name};
use super::bin::{Digest, Id};
use super::error::{Unknown, not_stored};
use super::log::Log;
use super::patience::{answered, is_definitive, pause};
use super::record::{Edit, Opened, Record, Txn, VERSION, is_remnant};
use super::state::Tail;
use super::ticket::{Caller, Ticket, Waiter, Work};
use crate::backend::{Cas, is_permanent, is_unsent, never_deleted};
use crate::error::{ErrorKind, check, fail};
use anyhow::Result;
use std::collections::VecDeque;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

const MAX_TABLES: usize = 4096;

pub(super) struct Committer {
    pub(super) log: Log,
    queue: Mutex<Queue>,
}

#[derive(Default)]
struct Queue {
    /// In the order they were asked for, which is that of the commits.
    waiting: VecDeque<Ticket>,
    /// While no task runs. No other record is proposed until its position is decided.
    in_doubt: Option<Proposal>,
    is_served: bool,
}

impl Queue {
    /// Whether anybody waits, forgetting those who don't any more.
    fn is_awaited(&mut self) -> bool {
        self.waiting.retain(|ticket| !ticket.caller.is_gone());
        !self.waiting.is_empty()
    }
}

/// What a record is about, apart from its position.
struct Content {
    txns: Vec<Txn>,
    edits: Vec<Edit>,
}

/// When there is nothing to write, or not any more. Looked at again after each lost position.
enum Goal {
    Write,
    Table(String),
    Close(u64),
}

impl Goal {
    fn is_met(&self, tail: &Tail) -> Result<bool> {
        match self {
            Goal::Write => Ok(false),
            Goal::Close(lsn) => Ok(tail.applied >= *lsn),
            Goal::Table(name) if tail.tables.id(name).is_some() => Ok(true),
            Goal::Table(_) => {
                check!(
                    InvalidInput,
                    tail.tables.len() < MAX_TABLES,
                    "a database has {MAX_TABLES} tables at most"
                );
                Ok(false)
            }
        }
    }
}

/// A record on its way to its position.
struct Proposal {
    key: String,
    /// Its position and its identifier.
    name: Unknown,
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

/// What a [`Fate`] means for whoever asked for it.
enum Outcome {
    Stored,
    Lost(Content),
    Failed(anyhow::Error),
    Left,
}

impl Committer {
    pub(super) fn new(log: Log) -> Self {
        Committer {
            log,
            queue: Mutex::default(),
        }
    }

    pub(super) async fn create_table(self: &Arc<Self>, name: &str, timeout: Duration) -> Result<()> {
        validate_table_name(name)?;
        let work = Work::CreateTable(name.to_string());
        self.submit(work).answer(timeout).await.map(drop)
    }

    pub(super) async fn commit(self: &Arc<Self>, batch: Batch, timeout: Duration) -> Result<Version> {
        batch.validate()?;
        self.submit(Work::Commit(batch)).answer(timeout).await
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
            self.submit(Work::Close(lsn)).answer(timeout).await?;
        }
    }

    fn lock(&self) -> MutexGuard<'_, Queue> {
        // Nothing panics halfway through a change of it.
        self.queue.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn submit(self: &Arc<Self>, work: Work) -> Waiter {
        let (ticket, waiter) = Ticket::new(work);
        let is_served = {
            let mut queue = self.lock();
            queue.waiting.push_back(ticket);
            std::mem::replace(&mut queue.is_served, true)
        };
        if !is_served {
            let turn = Turn {
                committer: Arc::clone(self),
                in_doubt: None,
                is_over: false,
            };
            tokio::spawn(turn.run());
        }
        waiter
    }

    fn is_awaited(&self, caller: Option<&Caller>) -> bool {
        caller.is_some_and(|caller| !caller.is_gone()) || self.lock().is_awaited()
    }

    async fn prepare(&self, work: Work) -> Result<(Goal, Content)> {
        let (goal, edit) = match work {
            Work::Commit(batch) => {
                if !batch.has_its_tables_in(&self.log.state.tail().tables) {
                    // Another process may have created it.
                    self.log.follow().await.map_err(not_stored)?;
                }
                let txn = Txn {
                    key: None,
                    writes: batch.resolve(&self.log.state.tail().tables)?,
                    data: None,
                };
                let content = Content {
                    txns: vec![txn],
                    edits: Vec::new(),
                };
                return Ok((Goal::Write, content));
            }
            Work::CreateTable(name) => (Goal::Table(name.clone()), Edit::CreateTable { name }),
            Work::Close(lsn) => (Goal::Close(lsn), Edit::Noop),
        };
        let content = Content {
            txns: Vec::new(),
            edits: vec![edit],
        };
        Ok((goal, content))
    }

    /// The record with `content` that goes right after `tail`.
    fn propose(&self, tail: &Tail, content: Content) -> Result<Proposal> {
        let log = &self.log;
        let lsn = tail.applied + 1;
        let record = Record {
            requires: VERSION,
            database: log.database,
            lsn,
            // Of this position alone: at another one it would tell of a write that isn't there.
            id: Id::random()?,
            previous: tail.digest,
            txns: content.txns,
            edits: content.edits,
        };
        let key = log.root.log(lsn);
        Ok(Proposal {
            sealed: record.seal(&key, &log.cipher)?,
            key,
            name: Unknown::of(lsn, record.id),
            record,
        })
    }

    /// Sends `proposal` until its position is decided, for as long as `caller` or anybody in the
    /// queue waits. `is_sent` is whether an earlier request may have written it, or may still
    /// do it: then it is looked for first.
    async fn decide(&self, proposal: &Proposal, mut is_sent: bool, caller: Option<&Caller>) -> Fate {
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

            if !self.is_awaited(caller) {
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
            if !self.is_awaited(caller) {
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
    is_over: bool,
}

enum Next {
    Decide,
    Serve(Ticket),
    Over,
}

impl Turn {
    async fn run(mut self) {
        loop {
            match self.next() {
                Next::Decide => {
                    // Those who asked for it have their answer.
                    self.decide(true, None).await;
                }
                Next::Serve(ticket) => self.serve(ticket).await,
                Next::Over => return,
            }
        }
    }

    fn next(&mut self) -> Next {
        let mut queue = self.committer.lock();
        if !queue.is_awaited() {
            // Under the same lock, or a ticket could come in between and nobody would serve it.
            queue.is_served = false;
            queue.in_doubt = self.in_doubt.take().or(queue.in_doubt.take());
            self.is_over = true;
            return Next::Over;
        }
        self.in_doubt = self.in_doubt.take().or(queue.in_doubt.take());
        // Unless somebody has read it in its position, or another one.
        let applied = self.committer.log.state.applied();
        self.in_doubt.take_if(|proposal| proposal.name.lsn() <= applied);
        if self.in_doubt.is_some() {
            return Next::Decide;
        }
        queue.waiting.pop_front().map_or(Next::Over, Next::Serve)
    }

    async fn serve(&mut self, ticket: Ticket) {
        let Ticket { work, mut caller } = ticket;
        let prepared = tokio::select! {
            biased;
            prepared = self.committer.prepare(work) => prepared,
            () = caller.gone() => return,
        };
        let (goal, mut content) = match prepared {
            Ok(prepared) => prepared,
            Err(error) => return caller.answer(Err(error)),
        };
        loop {
            let tail = self.committer.log.state.tail();
            let at = |lsn| Version { lsn, index: 0 };
            match goal.is_met(&tail) {
                Ok(false) => {}
                Ok(true) => return caller.answer(Ok(at(tail.applied))),
                Err(error) => return caller.answer(Err(error)),
            }
            let proposal = match self.committer.propose(&tail, content) {
                Ok(proposal) => proposal,
                Err(error) => return caller.answer(Err(not_stored(error))),
            };
            let name = proposal.name;
            if !caller.sends(name) {
                return;
            }
            self.in_doubt = Some(proposal);
            match self.decide(false, Some(&caller)).await {
                Outcome::Stored => return caller.answer(Ok(at(name.lsn()))),
                Outcome::Failed(error) => return caller.answer(Err(error)),
                // It only writes, so it holds after any other record too.
                Outcome::Lost(again) if caller.lost() => content = again,
                Outcome::Lost(_) | Outcome::Left => return,
            }
        }
    }

    /// Decides the position of the record in doubt, which stays there if it can't.
    async fn decide(&mut self, is_sent: bool, caller: Option<&Caller>) -> Outcome {
        let Some(proposal) = &self.in_doubt else {
            return Outcome::Left;
        };
        let name = proposal.name;
        let failure = match self.committer.decide(proposal, is_sent, caller).await {
            Fate::Left => return Outcome::Left,
            Fate::InDoubt(error) => {
                self.fail_all(&error);
                return Outcome::Failed(name.because(error));
            }
            Fate::Blocked(error) => {
                self.fail_all(&error);
                Some(error)
            }
            Fate::Altered => {
                self.in_doubt = None;
                return Outcome::Failed(name.because("its record was altered, and may say something else"));
            }
            Fate::NotSent(error) => Some(not_stored(error)),
            Fate::Lost => None,
            Fate::Won => {
                let Some(Proposal {
                    key, sealed, record, ..
                }) = self.in_doubt.take()
                else {
                    return Outcome::Left;
                };
                let applied = self.committer.log.state.apply(&key, record, Digest::of(&sealed));
                // It is stored, so no error may say that it isn't.
                return applied.map_or_else(|error| Outcome::Failed(name.because(error)), |()| Outcome::Stored);
            }
        };
        match (failure, self.in_doubt.take()) {
            (Some(error), _) => Outcome::Failed(error),
            (None, Some(Proposal { record, .. })) => Outcome::Lost(Content {
                txns: record.txns,
                edits: record.edits,
            }),
            (None, None) => Outcome::Left,
        }
    }

    /// Gives `error` to everybody in the queue, none of which was sent.
    fn fail_all(&self, error: &anyhow::Error) {
        let waiting = std::mem::take(&mut self.committer.lock().waiting);
        for ticket in waiting {
            let copy = anyhow::anyhow!("{error:#}");
            let kind = match ErrorKind::of(error) {
                kind @ (ErrorKind::Config | ErrorKind::Corrupt) => kind,
                _ => ErrorKind::Refused,
            };
            ticket.caller.answer(Err(kind.context(copy, "nothing was written")));
        }
    }
}

impl Drop for Turn {
    /// Its runtime was shut down, if it isn't over. Those in the queue can't wait for a task that
    /// is gone, and the next one to come starts another.
    fn drop(&mut self) {
        if self.is_over {
            return;
        }
        let waiting = {
            let mut queue = self.committer.lock();
            queue.is_served = false;
            queue.in_doubt = self.in_doubt.take().or(queue.in_doubt.take());
            std::mem::take(&mut queue.waiting)
        };
        drop(waiting);
    }
}
