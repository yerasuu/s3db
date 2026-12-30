//! What is asked of the task that commits, and how far each side has got. One may leave while
//! the other sends the record, so both agree on the stage under a lock: a caller that was told
//! "nothing was written" is never written later.

use super::Version;
use super::batch::{Batch, Condition, Resolved, Writes};
use super::drive::sleep;
use super::error::Unknown;
use super::queue::{Lack, Queue, Size};
use super::record::Sst;
use super::rows::{AT_ONCE, drop_apart};
use super::upload::{Apart, Lent, Running};
use crate::error::ErrorKind;
use anyhow::Result;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::time::Duration;
use tokio::runtime;
use tokio::sync::{Notify, oneshot};
use tokio::time::Instant;

pub(super) enum Work {
    Commit(Batch),
    /// A commit whose tables are known.
    Write(Resolved),
    CreateTable(String),
    /// Have something at this position, whatever it is.
    Close(u64),
    /// Move rows out of the log.
    Flush(Flush),
}

/// The rows of the records after `from` up to `to`, in SSTs that are stored.
pub(super) struct Flush {
    pub(super) from: u64,
    pub(super) to: u64,
    pub(super) add: Vec<Sst>,
}

impl Work {
    /// Whether it takes a record for itself.
    pub(super) fn is_change(&self) -> bool {
        match self {
            Work::Commit(_) | Work::Write(_) => false,
            Work::CreateTable(_) | Work::Close(_) | Work::Flush(_) => true,
        }
    }

    /// How many writes and conditions there are to free.
    fn count(&self) -> usize {
        match self {
            Work::Commit(batch) => batch.count(),
            Work::Write(resolved) => resolved.count(),
            Work::CreateTable(_) | Work::Close(_) | Work::Flush(_) => 0,
        }
    }

    /// The rows that go in an object of their own.
    fn apart(&mut self) -> Option<&mut Apart> {
        match self {
            Work::Write(Resolved {
                writes: Writes::Apart(apart),
                ..
            }) => Some(apart),
            _ => None,
        }
    }

    pub(super) fn is_uploading(&self) -> bool {
        match self {
            Work::Write(Resolved {
                writes: Writes::Apart(apart),
                ..
            }) => apart.is_running(),
            _ => false,
        }
    }

    /// The upload of its rows if there is one on its way, which is to be started again.
    pub(super) fn stop_upload(&mut self) -> Option<Running> {
        self.apart()?.stop()
    }
}

/// Frees `works`, which nobody waits for any more, in a thread apart if it takes longer than starting one does. Their
/// uploads stop at once.
pub(super) fn free_all(mut works: Vec<Work>) {
    let uploads: Vec<_> = works.iter_mut().filter_map(Work::stop_upload).collect();
    drop(uploads);
    if works.iter().map(Work::count).sum::<usize>() > AT_ONCE {
        drop_apart(works);
    }
}

/// The rows and the conditions of a commit whose caller has an answer or has left.
pub(super) struct Over {
    resolved: Resolved,
    _hold: Hold,
}

impl Over {
    pub(super) fn new(resolved: Resolved, hold: Hold) -> Self {
        Over { resolved, _hold: hold }
    }

    pub(super) fn count(&self) -> usize {
        self.resolved.count()
    }
}

/// Frees what is over, in a thread apart if it takes longer than starting one does.
pub(super) fn free_apart(done: Vec<Over>) {
    if done.iter().map(Over::count).sum::<usize>() > AT_ONCE {
        drop_apart(done);
    }
}

/// Kept along with what there is of a ticket, for [`Held`] to tell.
pub(super) struct Hold(#[expect(dead_code, reason = "only whether it is there matters")] Shared);

/// Whether something of a ticket whose caller left is still held by the task.
pub(super) struct Held(Weak<Progress>);

impl Held {
    pub(super) fn is_freed(&self) -> bool {
        self.0.strong_count() == 0
    }
}

/// What the task doesn't need of a commit while its record is on its way, nor afterwards unless that is lost.
struct Lending {
    /// None if they go in the record.
    rows: Option<Lent>,
    conditions: Vec<Condition>,
}

impl Lending {
    fn free(self) {
        if self.rows.as_ref().map_or(0, |rows| rows.len()) + self.conditions.len() > AT_ONCE {
            drop_apart(self);
        }
    }
}

/// How a [`Work`] ended that didn't fail.
pub(super) struct Done {
    pub(super) at: Version,
    /// `false` if there was no need to, or no use in it, by the time of its turn.
    pub(super) is_written: bool,
}

enum Stage {
    /// Nothing of it is stored, and nothing is on its way.
    Queued,
    /// In a record that is being sealed. Nothing is on its way, but it will be at once, and only then has the
    /// record the digest that an [`Unknown`] needs.
    Taken,
    /// In a record that may be stored.
    Sent(Unknown),
    /// The caller doesn't wait any more, and may have been given an answer.
    Gone,
}

type Shared = Arc<Progress>;

struct Progress {
    /// With what the ticket [lends](Ticket::lends). Under the same lock, so that nothing is lent to a caller who has
    /// left.
    stage: Mutex<(Stage, Option<Lending>)>,
    /// It isn't [`Stage::Taken`] any more. Only the caller waits for it.
    untaken: Notify,
}

/// Swaps the stage for what `next` says of it, and returns the one before.
fn advance(stage: &Shared, next: impl FnOnce(&Stage) -> Stage) -> Stage {
    let mut stage = stage.lock();
    let next = next(&stage.0);
    std::mem::replace(&mut stage.0, next)
}

impl Progress {
    fn lock(&self) -> MutexGuard<'_, (Stage, Option<Lending>)> {
        self.stage.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

pub(super) struct Ticket {
    /// Its place in the queue, for good.
    pub(super) number: u64,
    pub(super) since: Instant,
    /// The one that the call was made in.
    pub(super) runtime: runtime::Id,
    pub(super) size: Size,
    pub(super) work: Work,
    pub(super) caller: Caller,
}

/// The side of the task.
pub(super) struct Caller {
    answer: oneshot::Sender<Result<Done>>,
    stage: Shared,
}

/// The side of the caller. Dropping it is leaving without an answer.
pub(super) struct Waiter {
    answer: oneshot::Receiver<Result<Done>>,
    stage: Shared,
    queue: Arc<Queue>,
    number: u64,
}

impl Ticket {
    pub(super) fn new(number: u64, work: Work, size: Size, runtime: runtime::Id, queue: &Arc<Queue>) -> (Self, Waiter) {
        let (sender, receiver) = oneshot::channel();
        let stage = Arc::new(Progress {
            stage: Mutex::new((Stage::Queued, None)),
            untaken: Notify::new(),
        });
        let ticket = Ticket {
            number,
            since: Instant::now(),
            runtime,
            size,
            work,
            caller: Caller {
                answer: sender,
                stage: Arc::clone(&stage),
            },
        };
        let waiter = Waiter {
            answer: receiver,
            stage,
            queue: Arc::clone(queue),
            number,
        };
        (ticket, waiter)
    }

    /// Leaves its rows and its conditions within reach of the caller while a record is on its way: if the caller
    /// leaves, nobody needs them again, and the runtime with the record may not be driven any more.
    pub(super) fn lends(&mut self) {
        let Work::Write(resolved) = &mut self.work else { return };
        let lending = Lending {
            rows: match &mut resolved.writes {
                Writes::Apart(apart) => Some(apart.lend()),
                Writes::Inline(_) => None,
            },
            conditions: std::mem::take(&mut resolved.conditions),
        };
        let mut stage = self.caller.stage.lock();
        if matches!(stage.0, Stage::Gone) {
            drop(stage);
            // Whoever left since it was taken can't do it any more.
            return lending.free();
        }
        stage.1 = Some(lending);
    }

    /// The end of [`Self::lends`], if the caller is still there.
    pub(super) fn gets_back(&mut self) {
        let lent = self.caller.stage.lock().1.take();
        if let (Some(Lending { rows, conditions }), Work::Write(resolved)) = (lent, &mut self.work) {
            resolved.conditions = conditions;
            if let (Some(rows), Writes::Apart(apart)) = (rows, &mut resolved.writes) {
                apart.get_back(rows);
            }
        }
    }

    /// Nothing of it is on its way any more. `false` if it can't be sent again, as the caller
    /// left.
    pub(super) fn waits_again(&mut self) -> bool {
        // In this order, or one who leaves in between would take them from a ticket that goes back to the queue.
        self.gets_back();
        self.caller.moves_to(Stage::Queued)
    }
}

impl Caller {
    pub(super) fn is_gone(&self) -> bool {
        matches!(self.stage.lock().0, Stage::Gone)
    }

    pub(super) fn hold(&self) -> Hold {
        Hold(Arc::clone(&self.stage))
    }

    /// Returns once the caller doesn't wait any more.
    pub(super) async fn gone(&mut self) {
        self.answer.closed().await;
    }

    /// It goes in the record that is being put together. `false` if it mustn't, as the caller left.
    ///
    /// Without waiting for anything, what follows has to be [`Self::sends`], [`Ticket::waits_again`] or
    /// [`Self::answer`]: a caller who runs out of time waits for that.
    pub(super) fn goes_in(&self) -> bool {
        self.moves_to(Stage::Taken)
    }

    /// Its `record` is about to be sent, also if the caller left since it was taken.
    pub(super) fn sends(&self, record: Unknown) {
        self.moves_to(Stage::Sent(record));
    }

    fn moves_to(&self, stage: Stage) -> bool {
        let before = advance(&self.stage, |now| match now {
            Stage::Gone => Stage::Gone,
            Stage::Queued | Stage::Taken | Stage::Sent(_) => stage,
        });
        if let Stage::Taken = before {
            self.stage.untaken.notify_one();
        }
        !matches!(before, Stage::Gone)
    }

    pub(super) fn answer(self, answer: Result<Done>) {
        // Nobody is there for it if they left meanwhile.
        let _ = self.answer.send(answer);
    }
}

impl Waiter {
    /// The answer, or what can be said without one after `timeout`, if the task panicked, or once there is no way
    /// to go on, which `stopped` tells of.
    pub(super) async fn answer(
        mut self,
        timeout: Duration,
        stopped: impl Future<Output = anyhow::Error>,
    ) -> Result<Done> {
        // Whether the task is gone, and the answer with it.
        let mut is_lost = false;
        let failed = tokio::select! {
            biased;
            // First: with an answer nothing is left to be done for the others, by one who is about to leave.
            answered = &mut self.answer => match answered {
                Ok(answer) => return answer,
                Err(_) => {
                    is_lost = true;
                    Some(ErrorKind::Unavailable.tag(anyhow::anyhow!("the task that was committing panicked")))
                }
            },
            // Before the timeout, so that it is polled also if there is no time at all: calls that are always too
            // short would never find out that nobody drives the runtime of the task.
            error = stopped => Some(error),
            slept = sleep(timeout) => slept.err(),
        };
        let (kind, cause) = match failed {
            Some(error) => (ErrorKind::of(&error), format!("{error:#}")),
            None => (ErrorKind::Unavailable, format!("no answer in {timeout:?}")),
        };
        // For as long as it takes to seal a record, which nobody lets go of the thread for.
        let (stage, lack) = loop {
            if let Some(left) = self.leave(is_lost) {
                break left;
            }
            tokio::select! {
                biased;
                answered = &mut self.answer => match answered {
                    Ok(answer) => return answer,
                    Err(_) => is_lost = true,
                },
                () = self.stage.untaken.notified() => {}
            }
        };
        // It may have come between the deadline and leaving. None comes after that.
        if let Ok(answer) = self.answer.try_recv() {
            return answer;
        }
        Err(match stage {
            Stage::Sent(record) => record.because(cause),
            Stage::Queued | Stage::Taken | Stage::Gone => match lack.filter(|_| kind == ErrorKind::Unavailable) {
                Some(Lack::Queue) => ErrorKind::Overloaded.tag(anyhow::anyhow!(
                    "nothing was written: the queue of commits is full, and there was no room in {timeout:?}"
                )),
                Some(Lack::Memory) => ErrorKind::Overloaded.tag(anyhow::anyhow!(
                    "nothing was written: the rows that aren't flushed, or that a snapshot still needs, take up the \
                     memory there is for them, and there was no room in {timeout:?}: call Database::flush more often"
                )),
                None => kind.tag(anyhow::anyhow!("nothing was written: {cause}")),
            },
        })
    }

    /// The stage it was in, and which room it was still waiting for. `None` if it is [`Stage::Taken`], when
    /// nobody can tell yet what to answer: then it hasn't left, unless it leaves `anyway`.
    fn leave(&self, anyway: bool) -> Option<(Stage, Option<Lack>)> {
        // In this order, or the task could put it back in the queue after it was taken out.
        let (stage, lent) = {
            let mut now = self.stage.lock();
            if matches!(now.0, Stage::Taken) && !anyway {
                return None;
            }
            (std::mem::replace(&mut now.0, Stage::Gone), now.1.take())
        };
        if let Some(lent) = lent {
            lent.free();
        }
        Some((stage, self.queue.leave(self.number)))
    }
}

impl Drop for Waiter {
    fn drop(&mut self) {
        self.leave(true);
        // This one has it too.
        let is_held = Arc::strong_count(&self.stage) > 1;
        self.queue
            .has_one_less(is_held.then(|| Held(Arc::downgrade(&self.stage))));
    }
}
