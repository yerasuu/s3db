//! Writing to the log, sections 5.1 to 5.7 of `docs/s3db-commit-log.md`: one record at a time,
//! each with the transactions that were waiting, or with one change.
//!
//! It is done by a task, so that a caller who leaves doesn't take a request with them. The task
//! starts with the first ticket and ends when nobody waits, even with a record in doubt: that
//! one is left for the next.
//!
//! The task is of the runtime of whoever needed it first, which may stop being driven with others still
//! waiting, or be shut down. So those of other runtimes watch it, and one of them goes on from where it was
//! left. A thread of the handle would need no watching, but then the requests, waits and timeouts of a call
//! would go by another clock and another runtime than the call.

use super::batch::{Batch, Resolved, Writes, validate_table_name};
use super::bin::{Digest, Id};
use super::drive::{Drive, here, in_runtime, shut_down, sleep};
use super::error::{Unknown, not_stored, same_failure};
use super::log::Log;
use super::lookup::{Failure, Found, Objects, Wanted};
use super::patience::{answered, is_definitive, pause};
use super::queue::{Post, Queue, Size, Step, Watched};
use super::record::{At, Edit, Opened, Record, Txn, VERSION, is_remnant};
use super::state::{Current, Flushed, Shared, Tail};
use super::ticket::{Done, Flush, Hold, Over, Ticket, Work, free_apart};
use super::trim::missing;
use super::upload::Limit;
use super::{Options, Version};
use crate::backend::{Cas, is_permanent, is_unsent, never_deleted};
use crate::error::{ErrorKind, check, fail};
use anyhow::{Context, Result};
use std::collections::{BTreeMap, HashMap};
use std::hash::{BuildHasher, RandomState};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::runtime::Handle;

const MAX_TABLES: usize = 4096;
/// How many large transactions are stored at once, before the records that name them.
const MAX_UPLOADS_AT_ONCE: usize = 16;
/// How many writes and conditions are resolved without letting others at the thread. A record may have a
/// thousand transactions with ten thousand of them each.
const RESOLVED_AT_ONCE: usize = 4096;
/// How many conditions are read from the objects at once, or those of a single transaction. All that they need is in
/// memory meanwhile, and part of the work on them can't be done in smaller parts.
const READ_AT_ONCE: usize = 10_000;
/// How many objects with rows it takes as long to go over as to look for a row in memory, more or less.
const OBJECTS_FOR_ONE: usize = 8;
/// See [`Written`]: how many rows each of its parts has, more or less, and how many of those are freed without letting
/// others at the thread.
const WRITTEN_IN_PART: usize = 1024;
const PARTS_AT_ONCE: usize = 64;

pub(super) struct Committer {
    pub(super) log: Arc<Log>,
    queue: Arc<Queue>,
    uploads: Arc<Limit>,
    /// The last position where what was found is the remnant of a record, or 0 if that was looked into
    /// since.
    trimmed: AtomicU64,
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
    /// It has a remnant that can't be opened, so nobody can tell whose record it was. Or it is of this one, but
    /// with other bytes.
    Nameless(anyhow::Error),
    /// It has the record of somebody else, which is applied by now, or what is left of it. Then the
    /// handle [`Committer::is_behind`].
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
pub(super) struct Group {
    /// Those in the record: the ones with a transaction in the order of these, without their
    /// writes, or the one with the change.
    sent: Vec<Ticket>,
    /// Those with a condition that one of the others breaks. They can't be told until it is
    /// stored: it may end up nowhere, and they would look for it in vain.
    pub(super) beaten: Vec<Ticket>,
}

impl Group {
    pub(super) fn tickets(&self) -> impl Iterator<Item = &Ticket> {
        self.sent.iter().chain(&self.beaten)
    }

    pub(super) fn is_empty(&self) -> bool {
        self.tickets().next().is_none()
    }
}

/// A record whose position isn't decided.
pub(super) struct InDoubt {
    pub(super) proposal: Proposal,
    /// Empty once they have their answer.
    pub(super) group: Group,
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

/// What the first transaction without a [`Verdict`] is waiting for.
enum Need {
    Nothing,
    /// The commits of others.
    Log,
    /// The rows that it has conditions on.
    Rows,
    /// Its own rows, stored in an object.
    Upload,
    /// To be judged again: it went by one before it whose caller has left since.
    Another,
}

impl Committer {
    pub(super) fn new(log: Arc<Log>, options: Options) -> Self {
        let queue = Arc::new(Queue::new(options, Arc::clone(&log.state)));
        Committer {
            log,
            queue,
            uploads: Arc::new(Limit::new(MAX_UPLOADS_AT_ONCE)),
            trimmed: AtomicU64::new(0),
        }
    }

    pub(super) async fn create_table(self: &Arc<Self>, name: &str, timeout: Duration) -> Result<()> {
        validate_table_name(name)?;
        let work = Work::CreateTable(name.to_string());
        self.ask(work, Size::default(), timeout).await.map(drop)
    }

    pub(super) async fn commit(self: &Arc<Self>, batch: Batch, timeout: Duration) -> Result<Version> {
        batch.validate()?;
        let size = batch.size();
        let done = self.ask(Work::Commit(batch), size, timeout).await?;
        Ok(done.at)
    }

    pub(super) async fn settle(self: &Arc<Self>, unknown: Unknown, timeout: Duration) -> Result<bool> {
        let lsn = unknown.lsn();
        check!(InvalidInput, lsn > 0, "the first position of a log is 1");
        let found = in_runtime(async { Ok(tokio::time::timeout(timeout, self.find(unknown, timeout)).await) });
        let cause = match found.await {
            Ok(Ok(Ok(Some(is_stored)))) => return Ok(is_stored),
            Ok(Ok(Ok(None))) => fail!(
                Corrupt,
                "the log ends before position {lsn}, and whoever wrote there had read up to it: it lost records, or it \
                 is that of another database"
            ),
            // Whatever its class, it is of the look, and says nothing of the record.
            Ok(Ok(Err(error))) | Err(error) => format!("{error:#}"),
            Ok(Err(_)) => format!("no answer in {timeout:?}"),
        };
        Err(unknown.because(cause))
    }

    /// Whether the record is where it was sent to. `None` if the log doesn't get there.
    async fn find(self: &Arc<Self>, unknown: Unknown, timeout: Duration) -> Result<Option<bool>> {
        let (log, lsn) = (&self.log, unknown.lsn());
        // Up to where the log was followed when the record was found further on.
        let mut stopped = None;
        loop {
            let followed = log.follow_to(lsn).await;
            let applied = log.state.applied();
            // Also if that failed: whose record it is can be told without being able to apply it.
            if let Some((id, digest)) = log.name_at(lsn).await? {
                if followed.is_ok() && applied < lsn && stopped.replace(applied).is_none_or(|before| before < applied) {
                    // It has just got there. The handle is to know of what it says is stored, unless a
                    // record before it was lost: then it never gets any further.
                    continue;
                }
                return unknown.is(id, digest).map(Some);
            }
            followed?;
            if applied >= lsn {
                return Err(missing(&log.root.log(lsn)));
            }
            let applied = log.state.applied();
            if applied >= lsn {
                // The committer of this handle has just got it there.
                continue;
            }
            if applied + 1 < lsn {
                return Ok(None);
            }
            // It may still arrive, unless something else takes the position.
            self.ask(Work::Close(lsn), Size::default(), timeout).await?;
        }
    }

    /// Has `work` done, and waits for the answer.
    pub(super) async fn ask(self: &Arc<Self>, work: Work, size: Size, timeout: Duration) -> Result<Done> {
        // Before anything is locked or in the queue.
        let runtime = here().context("nothing was written")?;
        let (waiter, post) = self.queue.submit(work, size, runtime.id());
        if let Some(post) = post {
            self.start(&post, &runtime);
        }
        waiter.answer(timeout, self.watch()).await
    }

    /// Starts the task that has the place `post` in `runtime`.
    fn start(self: &Arc<Self>, post: &Post, runtime: &Handle) {
        let turn = Turn {
            committer: Arc::clone(self),
            post: post.number,
            in_doubt: None,
            hand: Vec::new(),
            unresolved: Vec::new().into_iter(),
            looked: 0,
            full: 0,
            look: None,
            done: Vec::new(),
            is_over: false,
        };
        post.work.put(turn.run());
        runtime.spawn(Drive(Arc::clone(&post.work)));
    }

    /// Has a task of this runtime go on if that of another one stops or is dropped, for as long as this is polled.
    /// It ends if there is no way to, with why: then there is none to wait for an answer either.
    async fn watch(self: &Arc<Self>) -> anyhow::Error {
        loop {
            let runtime = match here() {
                Ok(runtime) => runtime,
                Err(error) => return error,
            };
            let vacated = self.queue.vacated();
            tokio::pin!(vacated);
            vacated.as_mut().enable();
            let wait = match self.queue.relieve(runtime.id()) {
                Watched::Relieved(post, left) => {
                    tracing::debug!(
                        target: "s3db::db",
                        was_shut_down = left.is_none(),
                        "the runtime that was committing stopped: going on in another"
                    );
                    // Its request may still arrive. It is of a record in doubt from here on, and is looked for
                    // before anything else is sent.
                    drop(left);
                    self.start(&post, &runtime);
                    continue;
                }
                Watched::Waits(wait) => wait,
                Watched::ShutDown => {
                    return shut_down();
                }
            };
            let slept = tokio::select! {
                biased;
                () = vacated => Ok(()),
                slept = sleep(wait) => slept,
            };
            if let Err(error) = slept {
                return error;
            }
        }
    }

    /// Whether the next position was trimmed. The records from there on may not exist any more, so
    /// nothing can be sent until the log is followed, which goes by a checkpoint.
    fn is_behind(&self) -> bool {
        self.trimmed.load(Ordering::Relaxed) > self.log.state.applied()
    }

    fn is_awaited(&self, group: &Group) -> bool {
        group.tickets().any(|ticket| !ticket.caller.is_gone()) || self.queue.is_awaited()
    }

    /// The change that `work` still needs after `tail`, if it is one. Looked at again after each
    /// lost position.
    fn change(&self, work: &Work, tail: &Tail) -> Result<Option<Edit>> {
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
            // Others may have moved the same rows, or be about to delete the objects.
            Work::Flush(Flush { from, to, add })
                if tail.flushed == *from && add.iter().all(|sst| self.log.state.may_name(&sst.name)) =>
            {
                Ok(Some(Edit::Tables {
                    from: *from,
                    to: *to,
                    remove: Vec::new(),
                    add: add.clone(),
                }))
            }
            Work::Close(_) | Work::CreateTable(_) | Work::Flush(_) | Work::Commit(_) | Work::Write(_) => Ok(None),
        }
    }

    /// What becomes of each of `tickets`, in their order, in the next record. It
    /// stops short at the first one that needs something from the store: those behind it can't
    /// overtake it. `looked` is as in [`Turn`].
    ///
    /// There may be millions of conditions, so it lets others at the thread every so often. That is why it takes none
    /// of `tickets` for the record: their callers may leave meanwhile, and so may whoever drives this. It is
    /// [`Self::take_in`] that does it. What the log says may change too: whatever holds in a later state than the one
    /// that the record goes after is judged again, as that position is taken by then.
    async fn judge(&self, tickets: &[Ticket], looked: u64) -> (Vec<Verdict>, Need) {
        let resolved = tickets.iter().filter_map(|ticket| match &ticket.work {
            Work::Write(resolved) => Some((ticket, resolved)),
            _ => None,
        });
        let has_conditions = resolved.clone().any(|(_, resolved)| !resolved.conditions.is_empty());
        let rows = resolved.clone().map(|(_, resolved)| resolved.writes.len());
        let mut written = Written::new(if has_conditions { rows.sum() } else { 0 });
        let mut verdicts = Vec::with_capacity(tickets.len());
        let mut turns = Turns::of(&self.log.state);
        let mut need = Need::Nothing;
        'tickets: for (ticket, Resolved { writes, conditions }) in resolved {
            let mut verdict = Verdict::Holds;
            for condition in conditions {
                turns.condition().await;
                let holds = match written.get(condition.at()) {
                    // The version it would have is of a commit that nobody has been told of.
                    Some(is_there) => condition.version.is_none() && !is_there,
                    None => {
                        let Current::Known(version) = self.log.state.version(condition.at(), condition.flushed) else {
                            need = Need::Rows;
                            break 'tickets;
                        };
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
                Verdict::Broken if ticket.number >= looked => {
                    need = Need::Log;
                    break;
                }
                Verdict::Holds if !writes.is_ready(&self.log.state) => {
                    need = Need::Upload;
                    break;
                }
                Verdict::Holds if ticket.caller.is_gone() => verdict = Verdict::Gone,
                Verdict::Holds if has_conditions => {
                    for (row, is_there) in writes.written() {
                        turns.row().await;
                        written.insert(row, is_there);
                    }
                }
                Verdict::Holds | Verdict::Beaten | Verdict::Broken | Verdict::Gone => {}
            }
            verdicts.push(verdict);
        }
        written.free().await;
        (verdicts, need)
    }

    /// Takes those of `tickets` that hold for the record that is put together right after this, but for the callers
    /// who left since they were judged. Without waiting for anything until then: see [`Caller::goes_in`].
    ///
    /// Whoever comes after one of those may have been judged by what that one was to write, which nobody will ever
    /// write. So if it has conditions it has no verdict any more, and neither have those behind it.
    ///
    /// [`Caller::goes_in`]: super::ticket::Caller::goes_in
    fn take_in(tickets: &[Ticket], verdicts: &mut Vec<Verdict>, need: Need) -> Need {
        let mut has_left = false;
        for (number, ticket) in tickets.iter().enumerate().take(verdicts.len()) {
            let has_conditions = matches!(&ticket.work, Work::Write(resolved) if !resolved.conditions.is_empty());
            if has_left && has_conditions {
                verdicts.truncate(number);
                return Need::Another;
            }
            if matches!(verdicts[number], Verdict::Holds) && !ticket.caller.goes_in() {
                verdicts[number] = Verdict::Gone;
                has_left = true;
            }
        }
        need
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
                Ok((stored, Some(_))) => return self.recognize(proposal, &stored).await,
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
    async fn recognize(&self, proposal: &Proposal, stored: &[u8]) -> Fate {
        let Proposal { key, name, sealed, .. } = proposal;
        if stored == sealed.as_slice() {
            return Fate::Won;
        }
        if is_remnant(stored) {
            self.trimmed.store(name.lsn(), Ordering::Relaxed);
            let trimmed = self.log.name_in_remnant(key, stored, name.lsn());
            return match trimmed.and_then(|(id, digest)| name.is(id, digest)) {
                // It was stored, others went on from it, and it was trimmed since.
                Ok(true) => Fate::Won,
                Ok(false) => Fate::Lost,
                Err(error) => Fate::Nameless(error),
            };
        }
        let opened = match Opened::new(key, stored, &self.log.cipher) {
            Ok(opened) => opened,
            Err(error) => return Fate::InDoubt(error),
        };
        // Also its own record, since the next one has the digest of what is stored.
        let applied = self.log.apply(key, &opened, name.lsn(), stored).await;
        match (opened.id() == name.id(), applied) {
            (true, Ok(())) => Fate::Altered,
            (true, Err(error)) => Fate::InDoubt(error),
            (false, Ok(())) => Fate::Lost,
            // The position is taken for good, so there is no doubt about this one.
            (false, Err(error)) => Fate::Blocked(error),
        }
    }
}

/// When to let others at the thread, for whoever goes over the conditions of a whole record.
struct Turns {
    /// Of [`RESOLVED_AT_ONCE`], what looking for a row takes.
    each: usize,
    passed: usize,
}

impl Turns {
    /// Each object that is not flushed, or that is, may have to be asked whether it covers the row.
    fn of(state: &Shared) -> Self {
        let (_, Objects { ssts, data }) = state.objects();
        Turns {
            each: 1 + (ssts.len() + data.len()) / OBJECTS_FOR_ONE,
            passed: 0,
        }
    }

    async fn condition(&mut self) {
        self.pass(self.each).await;
    }

    async fn row(&mut self) {
        self.pass(1).await;
    }

    async fn pass(&mut self, count: usize) {
        self.passed += count;
        if self.passed >= RESOLVED_AT_ONCE {
            self.passed = 0;
            tokio::task::yield_now().await;
        }
    }
}

/// Whether each row that some transactions write is there after them.
///
/// In many small parts, each freed in one go. There may be millions of rows, and a single map would keep the thread
/// each time that it grew, and at the end.
struct Written<'a> {
    hasher: RandomState,
    parts: Vec<HashMap<At<'a>, bool>>,
}

impl<'a> Written<'a> {
    /// For `rows` at most.
    fn new(rows: usize) -> Self {
        let mut parts = Vec::new();
        parts.resize_with(rows.div_ceil(WRITTEN_IN_PART), HashMap::new);
        Written {
            hasher: RandomState::new(),
            parts,
        }
    }

    fn part_of(&self, row: At<'_>) -> Option<usize> {
        let parts = self.parts.len() as u64;
        let part = self.hasher.hash_one(row).checked_rem(parts)?;
        usize::try_from(part).ok()
    }

    fn get(&self, row: At<'a>) -> Option<bool> {
        self.parts.get(self.part_of(row)?)?.get(&row).copied()
    }

    fn insert(&mut self, row: At<'a>, is_there: bool) {
        if let Some(part) = self.part_of(row).and_then(|part| self.parts.get_mut(part)) {
            part.insert(row, is_there);
        }
    }

    /// Lets others at the thread meanwhile.
    async fn free(self) {
        for (number, part) in (1_usize..).zip(self.parts) {
            drop(part);
            if number.is_multiple_of(PARTS_AT_ONCE) {
                tokio::task::yield_now().await;
            }
        }
    }
}

/// Some rows that have to be read, by table and key, and the version after which one matters.
type Unread = BTreeMap<(u32, Vec<u8>), Option<Version>>;

/// The last version of each of some rows, and whether it is there with it.
type Versions = BTreeMap<(u32, Vec<u8>), Option<(Version, bool)>>;

fn wanted(rows: &Unread) -> Vec<Wanted<'_>> {
    let rows = rows.iter();
    rows.map(|((table, key), after)| Wanted {
        at: (*table, key.as_slice()),
        after: *after,
    })
    .collect()
}

fn versions_of(rows: Unread, found: Found<bool>) -> Versions {
    rows.into_keys().zip(found).collect()
}

impl Log {
    /// The rows that `works` have conditions on and that only the objects can tell of.
    async fn unread(&self, works: &[&mut Resolved], turns: &mut Turns) -> Unread {
        let mut unread = Unread::new();
        for condition in works.iter().flat_map(|resolved| &resolved.conditions) {
            turns.condition().await;
            if let Current::Unread(after) = self.state.version(condition.at(), condition.flushed) {
                unread.insert((condition.table, condition.key.clone()), after);
            }
        }
        unread
    }

    /// Tells the conditions of `first`, and of all the others if it can be done at once, what `objects` have of their
    /// rows. Those are the objects as of `as_of`.
    ///
    /// Some [`READ_AT_ONCE`] at a time, each asking the store once for each thing. What was told stays if this is
    /// dropped halfway.
    ///
    /// # Errors
    ///
    /// Only what keeps `first` from being told. What fails for another one may be of no matter by its turn.
    async fn read_conditions(
        &self,
        (as_of, objects): (Flushed, &Objects),
        first: &mut Work,
        others: &mut [Ticket],
    ) -> Result<()> {
        let works = std::iter::once(first).chain(others.iter_mut().map(|ticket| &mut ticket.work));
        let mut works: Vec<&mut Resolved> = works
            .filter_map(|work| match work {
                Work::Write(resolved) => Some(resolved),
                _ => None,
            })
            .collect();
        let mut turns = Turns::of(&self.state);
        let mut rest = works.as_mut_slice();
        let mut has_first = true;
        while !rest.is_empty() {
            let mut count = 0;
            let fit = rest.iter().take_while(|resolved| {
                count += resolved.conditions.len();
                count <= READ_AT_ONCE
            });
            let fit = fit.count().max(1);
            let (mut some, behind) = std::mem::take(&mut rest).split_at_mut(fit);
            rest = behind;
            let unread = self.unread(some, &mut turns).await;
            let read = self.find(objects, &wanted(&unread), |row| row.value.is_some()).await;
            let versions = match read {
                Ok(found) => versions_of(unread, found),
                Err(_) if has_first => {
                    // Nor is it known whether the first one needs what failed.
                    (some, rest) = (some.split_at_mut(1).0, &mut []);
                    let unread = self.unread(some, &mut turns).await;
                    let read = self.look_up(objects, &wanted(&unread), |row| row.value.is_some()).await;
                    match read {
                        Ok(found) => versions_of(unread, found),
                        // The state has gone on, so the next time others are read.
                        Err(Failure::TooOld) => return Ok(()),
                        Err(Failure::Other(error)) => return Err(error),
                    }
                }
                Err(_) => return Ok(()),
            };
            has_first = false;
            for condition in some.iter_mut().flat_map(|resolved| &mut resolved.conditions) {
                turns.condition().await;
                // Only if it was asked for. That it isn't there is an answer too.
                if let Some(&found) = versions.get(&(condition.table, condition.key.clone())) {
                    condition.flushed = Some(Flushed { found, ..as_of });
                }
            }
        }
        Ok(())
    }
}

/// The task that commits. There is one at most.
///
/// It may be dropped wherever it waits for something, because its runtime is shut down or another one goes on
/// with it. So no ticket may be anywhere but in these fields then.
struct Turn {
    committer: Arc<Committer>,
    /// The number of its [`Post`].
    post: u64,
    /// Kept here while its requests are on their way, so that it outlives this task.
    in_doubt: Option<InDoubt>,
    /// Those taken from the queue that are in no record, in their order.
    hand: Vec<Ticket>,
    /// The ones after them, while the tables of those are looked for.
    unresolved: std::vec::IntoIter<Ticket>,
    /// The state has every commit that was confirmed before the tickets under this number were
    /// asked for. Only to those can it be said that a table isn't there or a condition is broken:
    /// the handle doesn't follow the log on its own, and would say it forever.
    looked: u64,
    /// How many times it looked in vain for the flush of another process since it last had room.
    full: u32,
    /// The next one, while there is no room.
    look: Option<Look>,
    /// Transactions whose callers have their answer. Freeing the rows and the conditions of each takes up to a
    /// millisecond, and there may be many of them, so others are let at the thread in between. Not in a task or a
    /// thread apart while there are more: it would fight for the allocator with this one, and commits would take longer.
    done: Vec<Over>,
    is_over: bool,
}

/// Following the log for a flush that makes room.
type Look = Pin<Box<dyn Future<Output = Looked> + Send>>;

struct Looked {
    /// The state has every commit that was confirmed before the ticket of this number was asked for.
    end: u64,
    followed: Result<()>,
}

/// Looks at once the first time, and waits longer each time that it was in vain `before`.
fn look_again(committer: &Committer, before: u32) -> Look {
    let (log, queue) = (Arc::clone(&committer.log), Arc::clone(&committer.queue));
    Box::pin(async move {
        if before > 0 {
            pause(before - 1).await;
        }
        let end = queue.end();
        let followed = log.follow().await;
        Looked { end, followed }
    })
}

fn conflict() -> anyhow::Error {
    ErrorKind::Conflict.tag(anyhow::anyhow!(
        "nothing was written: a row that the batch has a condition on isn't as it requires"
    ))
}

impl Turn {
    async fn run(mut self) {
        loop {
            let applied = self.committer.log.state.applied();
            match self.committer.queue.next(&mut self.in_doubt, applied) {
                step @ (Step::Decide | Step::Change(_)) => self.beside_look(step).await,
                Step::Commits => {
                    (self.full, self.look) = (0, None);
                    self.commit().await;
                }
                Step::Full => self.wait_for_room().await,
                Step::Over => {
                    (self.is_over, self.look) = (true, None);
                    // Only now that the next commit starts another task: nobody may drive the runtime of this
                    // one any more, as all have their answer.
                    self.free_some();
                    free_apart(std::mem::take(&mut self.done));
                    return;
                }
                Step::Leave => {
                    (self.is_over, self.look) = (true, None);
                    // Here it might stay in memory for as long as nobody drives the runtime.
                    free_apart(std::mem::take(&mut self.done));
                    return;
                }
            }
        }
    }

    async fn change(&mut self, ticket: Ticket) {
        if self.committer.is_behind() {
            return self.look(vec![ticket]).await;
        }
        let tail = self.committer.log.state.tail();
        let edit = match self.committer.change(&ticket.work, &tail) {
            Ok(Some(edit)) => edit,
            Ok(None) => {
                let lsn = tail.applied;
                return ticket.caller.answer(Ok(Done {
                    at: Version { lsn, index: 0 },
                    is_written: false,
                }));
            }
            Err(error) => return ticket.caller.answer(Err(error)),
        };
        if ticket.caller.goes_in() {
            let group = Group {
                sent: vec![ticket],
                beaten: Vec::new(),
            };
            self.send(&tail, Vec::new(), vec![edit], group).await;
        }
    }

    async fn commit(&mut self) {
        let committer = Arc::clone(&self.committer);
        let Committer {
            log, queue, uploads, ..
        } = committer.as_ref();
        queue.fill().await;
        if committer.is_behind() {
            return self.look(queue.take()).await;
        }

        // Before looking at any row: a condition that holds in a later state than this one sends
        // the record to a position that is taken, and is looked at again. The other way round it
        // would pass over a commit.
        let tail = log.state.tail();
        let (tickets, behind) = self.resolve(queue.take(), &tail).await;
        // Here, as in [`Self::resolve`]: this can be dropped while they are judged.
        (self.hand, self.unresolved) = (tickets, behind.into_iter());
        let (mut verdicts, need) = committer.judge(&self.hand, self.looked).await;
        // Nothing may be waited for from here on until the record is sent.
        let need = Committer::take_in(&self.hand, &mut verdicts, need);
        let mut tickets = std::mem::take(&mut self.hand);
        let behind = std::mem::take(&mut self.unresolved);
        let mut behind: Vec<Ticket> = tickets.split_off(verdicts.len()).into_iter().chain(behind).collect();
        let judged = tickets.iter().zip(&verdicts);
        let held = judged.filter_map(|(ticket, verdict)| match verdict {
            Verdict::Holds | Verdict::Beaten => Some(ticket),
            Verdict::Broken | Verdict::Gone => None,
        });
        if queue.is_to_leave(held.chain(&behind)) {
            // Before sending anything: whoever is told here may be the last one to drive this runtime.
            for (ticket, verdict) in tickets.into_iter().zip(verdicts) {
                match verdict {
                    Verdict::Holds | Verdict::Beaten => behind.push(ticket),
                    Verdict::Broken => self.answer(ticket, Err(conflict())),
                    Verdict::Gone => self.leave_for_later(ticket.work, ticket.caller.hold()),
                }
            }
            return queue.give_back(behind);
        }
        if let Need::Upload = need {
            // Before sending those ahead: it goes on meanwhile.
            for ticket in &mut behind {
                if let Work::Write(Resolved {
                    writes: Writes::Apart(apart),
                    ..
                }) = &mut ticket.work
                {
                    apart.start(log, uploads);
                }
            }
        }
        let mut group = Group::default();
        let mut txns = Vec::with_capacity(tickets.len());
        for (mut ticket, verdict) in tickets.into_iter().zip(verdicts) {
            match verdict {
                Verdict::Holds => {
                    let Work::Write(resolved) = &mut ticket.work else {
                        continue;
                    };
                    txns.push(resolved.writes.txn());
                    group.sent.push(ticket);
                }
                Verdict::Beaten => group.beaten.push(ticket),
                Verdict::Broken => self.answer(ticket, Err(conflict())),
                Verdict::Gone => self.leave_for_later(ticket.work, ticket.caller.hold()),
            }
        }
        if !group.sent.is_empty() {
            queue.give_back(behind);
            return self.send(&tail, txns, Vec::new(), group).await;
        }
        match need {
            Need::Rows => self.read(behind).await,
            Need::Upload => self.upload(behind).await,
            Need::Another => queue.give_back(behind),
            // Without a need, those behind have to find their tables.
            Need::Log | Need::Nothing => self.look(behind).await,
        }
    }

    /// Finds the tables of `tickets`. Also returns those from the first one on that has to look
    /// for its own in the commits of others.
    ///
    /// It can be dropped halfway: no record is in doubt here, and none of `tickets` is in one. So whoever
    /// leaves meanwhile, or loses the runtime, is rightly told that nothing was written.
    async fn resolve(&mut self, tickets: Vec<Ticket>, tail: &Tail) -> (Vec<Ticket>, Vec<Ticket>) {
        self.hand = Vec::with_capacity(tickets.len());
        self.unresolved = tickets.into_iter();
        let mut gone_over = 0;
        while !self.unresolved.as_slice().is_empty() {
            // They are out of the queue, so those who come meanwhile can't get ahead of any.
            if gone_over >= RESOLVED_AT_ONCE {
                gone_over = 0;
                tokio::task::yield_now().await;
            }
            let Some(mut ticket) = self.unresolved.next() else {
                break;
            };
            if let Work::Commit(batch) = ticket.work {
                gone_over += batch.count();
                if ticket.number >= self.looked && !batch.has_its_tables_in(&tail.tables) {
                    ticket.work = Work::Commit(batch);
                    let behind = std::iter::once(ticket).chain(std::mem::take(&mut self.unresolved));
                    return (std::mem::take(&mut self.hand), behind.collect());
                }
                ticket.work = match batch.resolve(&tail.tables) {
                    Ok(batch) => Work::Write(batch),
                    Err(error) => {
                        ticket.caller.answer(Err(error));
                        continue;
                    }
                };
            }
            self.hand.push(ticket);
        }
        (std::mem::take(&mut self.hand), Vec::new())
    }

    /// Reads what others have committed, for the first of `tickets`, and for all that are waiting
    /// by now.
    async fn look(&mut self, tickets: Vec<Ticket>) {
        self.hand = tickets;
        let Some(first) = self.hand.first_mut() else { return };
        let Committer {
            log, queue, trimmed, ..
        } = self.committer.as_ref();
        let end = queue.end();
        let followed = tokio::select! {
            biased;
            followed = log.follow() => Some(followed),
            // Whoever is next may not have to look.
            () = first.caller.gone() => None,
        };
        let mut tickets = std::mem::take(&mut self.hand);
        match followed {
            None => {}
            Some(Ok(())) => {
                self.looked = end;
                // Also if it found nothing there: then the position is free.
                trimmed.store(0, Ordering::Relaxed);
            }
            Some(Err(error)) => {
                let error = not_stored(error);
                let first = tickets.remove(0);
                queue.give_back(tickets);
                if self.committer.is_behind() && is_definitive(&error) {
                    // None of them can be sent without what couldn't be read.
                    queue.fail_all(&error);
                }
                return first.caller.answer(Err(error));
            }
        }
        queue.give_back(tickets);
    }

    /// Waits until the first commit has room for its rows, or there is something else to do.
    ///
    /// Nobody else may be following the log for this handle, and it learns of the flush of another process only
    /// there. So it is followed now and then: otherwise a handle that only commits would never commit again.
    async fn wait_for_room(&mut self) {
        let committer = Arc::clone(&self.committer);
        let Committer { log, queue, .. } = committer.as_ref();
        log.state.sweep_rest();
        let before = self.full;
        let mut look = self.look.take().unwrap_or_else(|| look_again(&committer, before));
        loop {
            tokio::select! {
                biased;
                looked = &mut look => return self.has_looked(looked),
                () = log.state.freed() => {}
                () = queue.changed() => {}
            }
            log.state.sweep_rest();
            if !queue.is_stuck() {
                self.look = Some(look);
                return;
            }
        }
    }

    fn has_looked(&mut self, Looked { end, followed }: Looked) {
        self.full = self.full.saturating_add(1);
        match followed {
            Ok(()) => {
                self.looked = end;
                self.committer.trimmed.store(0, Ordering::Relaxed);
            }
            // Nor could any of them be sent.
            Err(error) if is_definitive(&error) => self.committer.queue.fail_all(&error),
            // As long as they wait there may be an answer yet.
            Err(error) => tracing::debug!(target: "s3db::db", %error, "looking for a flush"),
        }
    }

    /// Does `step`, a change or a record in doubt, and goes on meanwhile with the look for a flush, if there is one.
    ///
    /// Without that a change after another would keep the look from ever ending. Nor can it be left halfway
    /// until the change ends: it may have what the change needs of the store, as one of a few permits.
    async fn beside_look(&mut self, step: Step) {
        let mut look = self.look.take();
        let mut looked = None;
        {
            let step = async {
                match step {
                    Step::Change(ticket) => self.change(ticket).await,
                    _ => self.decide(true).await,
                }
            };
            tokio::pin!(step);
            loop {
                let Some(going_on) = &mut look else {
                    step.await;
                    break;
                };
                tokio::select! {
                    biased;
                    () = &mut step => break,
                    ended = going_on => {
                        looked = Some(ended);
                        look = None;
                    }
                }
            }
        }
        self.look = look;
        if let Some(looked) = looked {
            self.has_looked(looked);
        }
    }

    /// Waits until the object of the first of `tickets` is stored. Those of the others go on, also
    /// after this.
    async fn upload(&mut self, tickets: Vec<Ticket>) {
        self.hand = tickets;
        if let Some(first) = self.hand.first_mut()
            && let Work::Write(resolved) = &mut first.work
            && let Writes::Apart(apart) = &mut resolved.writes
        {
            let ended = tokio::select! {
                biased;
                ended = apart.end() => ended,
                () = first.caller.gone() => Ok(()),
            };
            if let Err(error) = ended {
                self.hand.remove(0).caller.answer(Err(not_stored(error)));
            }
        }
        // Those that ended with it go in the same record.
        let mut next = 0;
        while let Some(ticket) = self.hand.get_mut(next) {
            let ended = match &mut ticket.work {
                Work::Write(Resolved {
                    writes: Writes::Apart(apart),
                    ..
                }) if apart.has_ended() => apart.end().await,
                _ => Ok(()),
            };
            match ended {
                Ok(()) => next += 1,
                Err(error) => self.hand.remove(next).caller.answer(Err(not_stored(error))),
            }
        }
        self.committer.queue.give_back(std::mem::take(&mut self.hand));
    }

    /// Reads what the objects have of the rows that `tickets` have conditions on: of those of the first
    /// one, and of all the others if it can be done at once.
    async fn read(&mut self, tickets: Vec<Ticket>) {
        let Committer { log, queue, .. } = self.committer.as_ref();
        let (as_of, objects) = log.state.objects();
        self.hand = tickets;
        let Some((Ticket { work, caller, .. }, others)) = self.hand.split_first_mut() else {
            return;
        };
        let read = tokio::select! {
            biased;
            read = log.read_conditions((as_of, &objects), work, others) => read,
            () = caller.gone() => Ok(()),
        };
        let mut tickets = std::mem::take(&mut self.hand);
        if let Err(error) = read {
            tickets.remove(0).caller.answer(Err(not_stored(error)));
        }
        queue.give_back(tickets);
    }

    /// Sends a record with `txns` or `edits`, right after `tail`, and answers `group`.
    ///
    /// Nothing may wait before the callers have the name of the record: those who leave wait for it.
    async fn send(&mut self, tail: &Tail, txns: Vec<Txn>, edits: Vec<Edit>, group: Group) {
        let log = &self.committer.log;
        let lsn = tail.applied + 1;
        let key = log.root.log(lsn);
        // Of this position alone: at another one it would tell of a write that isn't there.
        let sealed = Id::random().and_then(|id| {
            let record = Record {
                requires: VERSION,
                database: log.database,
                lsn,
                id,
                previous: tail.digest,
                txns,
                edits,
            };
            let sealed = record.seal(&key, &log.cipher)?;
            Ok((record, sealed))
        });
        match sealed {
            Ok((record, sealed)) => {
                let name = Unknown::of(lsn, record.id, Digest::of(&sealed));
                let mut group = group;
                for ticket in group.sent.iter_mut().chain(&mut group.beaten) {
                    ticket.lends();
                }
                for ticket in &group.sent {
                    ticket.caller.sends(name);
                }
                let proposal = Proposal {
                    key,
                    name,
                    sealed,
                    record,
                };
                self.in_doubt = Some(InDoubt { proposal, group });
                self.decide(false).await;
            }
            Err(error) => {
                self.committer.queue.give_back(group.beaten);
                self.fail_each(group.sent, not_stored(error));
            }
        }
    }

    /// Keeps `work`, which is over, in [`Self::done`].
    fn leave_for_later(&mut self, work: Work, hold: Hold) {
        if let Work::Write(mut resolved) = work {
            if let Writes::Apart(apart) = &mut resolved.writes {
                // At once, as the rows may stay for as long as nobody drives the runtime.
                apart.forget_upload();
            }
            self.done.push(Over::new(resolved, hold));
        }
    }

    fn answer(&mut self, ticket: Ticket, answer: Result<Done>) {
        let hold = ticket.caller.hold();
        ticket.caller.answer(answer);
        self.leave_for_later(ticket.work, hold);
    }

    /// Frees what is in [`Self::done`] for as long as the thread may be kept. Returns how much that was, out of
    /// [`RESOLVED_AT_ONCE`].
    fn free_some(&mut self) -> usize {
        let mut freed = 0;
        while freed < RESOLVED_AT_ONCE
            && let Some(over) = self.done.pop()
        {
            // One at least for each, as there may be thousands with nothing left in them.
            freed += over.count().max(1);
        }
        freed
    }

    /// With nobody else waiting this has to end first, without letting go of the thread: what is left is up to
    /// [`Self::run`] then.
    async fn free_done(&mut self) {
        while !self.done.is_empty() && self.committer.queue.goes_on() {
            if self.free_some() >= RESOLVED_AT_ONCE {
                tokio::task::yield_now().await;
            }
        }
    }

    /// Gives the same `error` to all of `tickets`.
    fn fail_each(&mut self, mut tickets: Vec<Ticket>, error: anyhow::Error) {
        let last = tickets.pop();
        for ticket in tickets {
            self.answer(ticket, Err(same_failure(&error)));
        }
        if let Some(last) = last {
            self.answer(last, Err(error));
        }
    }

    fn leave_unknown(&mut self, tickets: Vec<Ticket>, name: Unknown, cause: impl std::fmt::Display) {
        for ticket in tickets {
            self.answer(ticket, Err(name.because(&cause)));
        }
    }

    /// Decides the position of the record in doubt, which stays there if it can't, and answers
    /// its group or gives it back to the queue.
    async fn decide(&mut self, is_sent: bool) {
        let committer = Arc::clone(&self.committer);
        let Committer { log, queue, .. } = committer.as_ref();
        let Some(InDoubt { proposal, group }) = &mut self.in_doubt else {
            return;
        };
        let name = proposal.name;
        // Whoever left them behind can't have them dropped with the task while it is sending.
        free_apart(std::mem::take(&mut self.done));
        queue.sends(true);
        let fate = committer.decide(proposal, is_sent, group).await;
        match fate {
            Fate::InDoubt(_) | Fate::Left => {}
            Fate::Won | Fate::Altered | Fate::Nameless(_) | Fate::Lost | Fate::Blocked(_) | Fate::NotSent(_) => {
                queue.decided();
            }
        }

        if let Fate::Won = fate {
            // With the record still in doubt: if the task goes no further, the next one finds it stored.
            let digest = name.sent();
            let losing = log.state.losing(&proposal.key, &proposal.record, digest).await;
            queue.sends(false);
            let Some(InDoubt { proposal, group }) = self.in_doubt.take() else {
                return;
            };
            let Proposal { key, record, .. } = proposal;
            let Group { sent, beaten } = group;
            let applied = losing.and_then(|losing| log.state.apply(&key, record, digest, &losing));
            if let Err(error) = applied {
                // It is stored, so no error may say that it isn't.
                queue.give_back(beaten);
                return self.leave_unknown(sent, name, error);
            }
            for (index, mut ticket) in (0..).zip(sent) {
                let lsn = name.lsn();
                // Or the caller would have to free them.
                ticket.gets_back();
                let at = Version { lsn, index };
                self.answer(ticket, Ok(Done { at, is_written: true }));
            }
            for mut ticket in beaten {
                ticket.gets_back();
                self.answer(ticket, Err(conflict()));
            }
            return self.free_done().await;
        }

        queue.sends(false);
        let Group { mut sent, beaten } = std::mem::take(group);
        // Nothing of theirs was sent. First, so that what stops the queue reaches them too.
        queue.give_back(beaten);
        match fate {
            // Whoever is left in the group is only there because they left meanwhile.
            Fate::Won | Fate::Left => {}
            Fate::InDoubt(error) => {
                queue.fail_all(&error);
                self.leave_unknown(sent, name, error);
            }
            Fate::Altered => {
                self.in_doubt = None;
                self.leave_unknown(sent, name, "its record was altered, and may say something else");
            }
            Fate::Nameless(error) => {
                self.in_doubt = None;
                self.leave_unknown(sent, name, error);
            }
            Fate::NotSent(error) => {
                self.in_doubt = None;
                self.fail_each(sent, not_stored(error));
            }
            Fate::Blocked(error) => {
                self.in_doubt = None;
                queue.fail_all(&error);
                self.fail_each(sent, error);
            }
            Fate::Lost => {
                let txns = self.in_doubt.take().map(|in_doubt| in_doubt.proposal.record.txns);
                for (ticket, txn) in sent.iter_mut().zip(txns.into_iter().flatten()) {
                    if let Work::Write(resolved) = &mut ticket.work {
                        resolved.writes.take_back(txn);
                    }
                }
                queue.give_back(sent);
            }
        }
        self.free_done().await;
    }
}

impl Drop for Turn {
    /// If it isn't over, its runtime was shut down, or it was taken from it, or it panicked.
    fn drop(&mut self) {
        if self.is_over {
            return;
        }
        let tickets = std::mem::take(&mut self.hand).into_iter();
        let tickets = tickets.chain(std::mem::take(&mut self.unresolved));
        self.committer.queue.abandon(self.post, self.in_doubt.take(), tickets);
        // Whoever drops this has a runtime to go on with.
        free_apart(std::mem::take(&mut self.done));
    }
}
