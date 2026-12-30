//! Something that many need and that one of them is enough to do: section 5.5 of `docs/s3db-commit-log.md`.

use super::drive::{PATIENCE, sleep};
use anyhow::Result;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Instant;
use tokio::sync::Notify;

/// Whose turn it is. Nobody keeps it for good, as a caller whose runtime isn't driven any more may have it: one of
/// those who wait goes on after [`PATIENCE`], and the others wait for that one.
#[derive(Default)]
pub(super) struct Relay {
    last: Mutex<Last>,
    ended: Notify,
}

#[derive(Default)]
struct Last {
    number: u64,
    /// In time of the system: the clock of each runtime may be paused on its own. `None` once it ended.
    since: Option<Instant>,
}

/// It ends when this is dropped, whether it was done or not.
pub(super) struct Turn<'a> {
    relay: &'a Relay,
    number: u64,
}

impl Relay {
    fn last(&self) -> MutexGuard<'_, Last> {
        self.last.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The turn, or `None` after waiting for that of another one. Either way it may be done by now.
    ///
    /// # Errors
    ///
    /// If it is polled outside of a runtime.
    pub(super) async fn turn(&self) -> Result<Option<Turn<'_>>> {
        let ended = self.ended.notified();
        tokio::pin!(ended);
        // Before looking, so that one that ends in between isn't missed.
        ended.as_mut().enable();
        let left = {
            let mut last = self.last();
            let left = last.since.map(|since| PATIENCE.saturating_sub(since.elapsed()));
            match left.filter(|left| !left.is_zero()) {
                Some(left) => left,
                None => {
                    last.number += 1;
                    last.since = Some(Instant::now());
                    let number = last.number;
                    return Ok(Some(Turn { relay: self, number }));
                }
            }
        };
        tokio::select! {
            biased;
            () = ended => {}
            slept = sleep(left) => slept?,
        }
        Ok(None)
    }
}

impl Drop for Turn<'_> {
    fn drop(&mut self) {
        let mut last = self.relay.last();
        // Otherwise it is that of whoever went on instead.
        if last.number == self.number {
            last.since = None;
        }
        drop(last);
        self.relay.ended.notify_waiters();
    }
}
