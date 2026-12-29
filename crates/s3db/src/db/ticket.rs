//! What is asked of the task that commits, and how far each side has got. One may leave while
//! the other sends the record, so both agree on the stage under a lock: a caller that was told
//! "nothing was written" is never written later.

use super::Version;
use super::batch::Batch;
use super::error::Unknown;
use crate::error::ErrorKind;
use anyhow::Result;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;
use tokio::sync::oneshot;

pub(super) enum Work {
    Commit(Batch),
    CreateTable(String),
    /// Have something at this position, whatever it is.
    Close(u64),
}

enum Stage {
    /// Nothing of it is stored, and nothing is on its way.
    Queued,
    /// In a record that may be stored.
    Sent(Unknown),
    /// The caller doesn't wait any more, and may have been given an answer.
    Gone,
}

type Shared = Arc<Mutex<Stage>>;

/// Swaps the stage for what `next` says of it, and returns the one before.
fn advance(stage: &Shared, next: impl FnOnce(&Stage) -> Stage) -> Stage {
    let mut stage = stage.lock().unwrap_or_else(PoisonError::into_inner);
    let next = next(&stage);
    std::mem::replace(&mut stage, next)
}

pub(super) struct Ticket {
    pub(super) work: Work,
    pub(super) caller: Caller,
}

/// The side of the task.
pub(super) struct Caller {
    answer: oneshot::Sender<Result<Version>>,
    stage: Shared,
}

/// The side of the caller. Dropping it is leaving without an answer.
pub(super) struct Waiter {
    answer: oneshot::Receiver<Result<Version>>,
    stage: Shared,
}

impl Ticket {
    pub(super) fn new(work: Work) -> (Self, Waiter) {
        let (sender, receiver) = oneshot::channel();
        let stage = Arc::new(Mutex::new(Stage::Queued));
        let caller = Caller {
            answer: sender,
            stage: Arc::clone(&stage),
        };
        let waiter = Waiter {
            answer: receiver,
            stage,
        };
        (Ticket { work, caller }, waiter)
    }
}

impl Caller {
    pub(super) fn is_gone(&self) -> bool {
        let stage = self.stage.lock().unwrap_or_else(PoisonError::into_inner);
        matches!(*stage, Stage::Gone)
    }

    /// Returns once the caller doesn't wait any more.
    pub(super) async fn gone(&mut self) {
        self.answer.closed().await;
    }

    /// Its record is about to be sent. `false` if it mustn't be, as the caller left.
    pub(super) fn sends(&self, record: Unknown) -> bool {
        self.moves_to(Stage::Sent(record))
    }

    /// Another record has the position. `false` if it can't go to the next one, as the caller
    /// left: they were told that it may be in that position and nowhere else.
    pub(super) fn lost(&self) -> bool {
        self.moves_to(Stage::Queued)
    }

    fn moves_to(&self, stage: Stage) -> bool {
        let before = advance(&self.stage, |now| match now {
            Stage::Gone => Stage::Gone,
            Stage::Queued | Stage::Sent(_) => stage,
        });
        !matches!(before, Stage::Gone)
    }

    pub(super) fn answer(self, answer: Result<Version>) {
        // Nobody is there for it if they left meanwhile.
        let _ = self.answer.send(answer);
    }
}

impl Waiter {
    /// The answer, or what can be said without one after `timeout`, or if the task died.
    pub(super) async fn answer(mut self, timeout: Duration) -> Result<Version> {
        let answered = tokio::time::timeout(timeout, &mut self.answer).await;
        let cause = match answered {
            Ok(Ok(answer)) => return answer,
            Ok(Err(_)) => "the runtime that was committing was shut down".to_string(),
            Err(_) => format!("no answer in {timeout:?}"),
        };
        let stage = self.leave();
        // It may have come between the deadline and leaving. None comes after that.
        if let Ok(answer) = self.answer.try_recv() {
            return answer;
        }
        Err(match stage {
            Stage::Sent(record) => record.because(cause),
            Stage::Queued | Stage::Gone => ErrorKind::Unavailable.tag(anyhow::anyhow!("nothing was written: {cause}")),
        })
    }

    fn leave(&self) -> Stage {
        advance(&self.stage, |_| Stage::Gone)
    }
}

impl Drop for Waiter {
    fn drop(&mut self) {
        self.leave();
    }
}
