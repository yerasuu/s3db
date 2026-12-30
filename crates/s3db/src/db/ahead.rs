//! Reading the log ahead, section 7.2 of `docs/s3db-commit-log.md`: several records at once, which are given
//! one by one in their order. One after another, whoever is far behind waits for the store once for each.

use super::log::Log;
use super::patience::insist;
use anyhow::Result;
use futures::StreamExt;
use futures::stream::FuturesOrdered;
use std::collections::VecDeque;
use tokio::sync::{Semaphore, SemaphorePermit};

/// How many records are asked for at once, and so how many are in memory before their turn. One has little more
/// than 1 MiB.
pub(super) const MAX_READS: usize = 16;

/// What the calls of a handle read ahead between all of them, besides the one that each has to read anyway. Many that
/// are far behind would otherwise have as many times [`MAX_READS`] in memory. None waits for it: a call may have been
/// left halfway for good.
pub(super) fn spare() -> Semaphore {
    Semaphore::new(MAX_READS - 1)
}

/// What is at a position.
pub(super) struct Read {
    pub(super) lsn: u64,
    pub(super) key: String,
    /// `None` if nothing was there.
    pub(super) stored: Option<Vec<u8>>,
    /// The newest checkpoint known to be damaged before this was asked for: there was a record where it is of,
    /// so this can't have been the end of the log if it is before that.
    pub(super) damaged: u64,
}

/// The records after the last one that is applied.
pub(super) struct Ahead<'a> {
    log: &'a Log,
    /// Those read and not given yet, in order. If one is no record, or couldn't be read, it is the last one.
    arrived: VecDeque<(u64, Result<Read>)>,
    /// For those of [`Self::arrived`].
    spare: Vec<SemaphorePermit<'a>>,
    /// How many to ask for the next time. One at first, as most of the time there is nothing new, and twice as
    /// many each time that all of them were there.
    width: usize,
}

impl<'a> Ahead<'a> {
    pub(super) fn new(log: &'a Log) -> Self {
        Ahead {
            log,
            arrived: VecDeque::new(),
            spare: Vec::new(),
            width: 1,
        }
    }

    /// Forgets what was read, so that the next one is of a request that isn't sent yet.
    pub(super) fn start_again(&mut self) {
        self.arrived.clear();
        self.spare.clear();
    }

    /// The first position that isn't applied. `None` if it is past `last`, and none after that one is asked for.
    pub(super) async fn next(&mut self, last: u64) -> Result<Option<Read>> {
        loop {
            while let Some((lsn, read)) = self.arrived.pop_front() {
                let next = self.log.state.applied() + 1;
                // Another call of the same handle may have got further meanwhile.
                if lsn < next {
                    continue;
                }
                if lsn == next {
                    return read.map(Some);
                }
                self.start_again();
            }
            let next = self.log.state.applied() + 1;
            if next > last {
                return Ok(None);
            }
            self.read(next, last).await;
        }
    }

    /// Reads from `next` on. No request goes on after this: nobody would drive it while the caller waits for
    /// something else of the store, and it might have the last permit that this takes.
    async fn read(&mut self, next: u64, last: u64) {
        self.start_again();
        let more = usize::try_from(last - next).unwrap_or(usize::MAX).min(self.width - 1);
        self.spare
            .extend((0..more).map_while(|_| self.log.spare.try_acquire().ok()));
        let mut asked: FuturesOrdered<_> = (next..=last)
            .take(1 + self.spare.len())
            .map(|lsn| read(self.log, lsn))
            .collect();
        while let Some((lsn, read)) = asked.next().await {
            let is_there = read.as_ref().is_ok_and(|read| read.stored.is_some());
            self.arrived.push_back((lsn, read));
            if !is_there {
                // What is behind it has no say, so it isn't waited for either.
                return;
            }
        }
        self.width = MAX_READS.min(self.width * 2);
    }
}

async fn read(log: &Log, lsn: u64) -> (u64, Result<Read>) {
    let damaged = log.past.damaged();
    let key = log.root.log(lsn);
    // A cache may remember that nothing was there.
    let stored = insist(&key, || log.backend.get_uncached(&key)).await;
    let read = stored.map(|(stored, etag)| Read {
        lsn,
        key,
        stored: etag.map(|_| stored),
        damaged,
    });
    (lsn, read)
}
