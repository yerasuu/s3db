//! When a write to a [`Table`](super::Table) counts as done, and how the ones
//! waiting for the bucket share a flush.

use crate::error::ErrorKind;

/// What an `Ok` from [`Table::put`](super::Table::put),
/// [`Table::put_typed`](super::Table::put_typed) and
/// [`Table::delete`](super::Table::delete) promises. Asked for when a table is
/// opened to write, with no default, because neither answer suits every table: one
/// can lose rows it said were written, and the other costs several requests to the
/// bucket for each write that isn't made along with others.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Acknowledge {
    /// The write is on this machine's disk, in the table's log. **Losing the disk
    /// or the machine before the next flush loses it**, and nobody else sees it
    /// until then.
    ///
    /// Makes no request, so it is as fast as the disk, unless nobody flushes in time: a write
    /// that finds [`TableConfig::max_unflushed_bytes`](super::TableConfig::max_unflushed_bytes)
    /// taken, or the log four times that, flushes first. For rows that can be
    /// produced again, or whose loss since the last flush is acceptable.
    InLocalLog,
    /// The write is in the bucket and the manifest lists it: every reader sees it,
    /// and it needs nothing of this machine any more.
    ///
    /// Writes under way at the same time share a flush, so **write concurrently**.
    /// A flush takes three or four requests one after another: at 100 ms per request, a
    /// caller that waits for each write before the next gets two or three done per
    /// second, while any number of them waiting together go out in one flush.
    ///
    /// Each of those flushes adds an SSTable to the manifest, which has room for some
    /// 1,600 with short keys and about fifteen with the longest, so
    /// [`tick`](super::tick) has to run all the time to compact them. A compaction
    /// rewrites the whole table and is due every four SSTables: this isn't for a large
    /// table with a steady trickle of writes. Once the manifest is full, every write
    /// fails until a compaction makes room.
    ///
    /// # Errors
    ///
    /// The [`ErrorKind`] says what became of the write:
    ///
    /// - [`Unconfirmed`](crate::ErrorKind::Unconfirmed): it isn't known to be in the
    ///   bucket and **may be published already, or later**. Unless the local log is what
    ///   failed, the write is in it and this handle reads it: the next write or flush that
    ///   works takes it along, and so does the next handle to open the log. That is so for
    ///   a full manifest too. Writing the same again is safe while nobody has written the
    ///   key since.
    /// - Any other: it won't be published. Either it was refused before reaching the
    ///   log, or another writer has the table and it is only in this one's log, for
    ///   [`Table::read_log`](super::Table::read_log): the text says which.
    ///
    /// A call dropped before it returns, by a timeout for example, leaves its write
    /// like an `Unconfirmed` one.
    InBucket,
}

/// Where the flushes of a table are, for a write to know whether one took it.
#[derive(Debug, Default)]
pub(super) struct Progress {
    /// How many flushes have taken rows out of the memtable. While it stays the same,
    /// no manifest has a row that wasn't there already.
    pub(super) drains: u64,
    /// The last of `drains` whose rows the manifest lists, and with them those of every
    /// earlier one: a flush takes along what the one before didn't publish.
    published: u64,
    /// The last of `drains` whose rows were in a manifest sent to the store, which may
    /// have kept it whatever it answered.
    offered: u64,
    /// How many flushes have begun, those that failed before taking any row included.
    attempts: u64,
    failure: Option<Failure>,
    /// How many there have been.
    failures: u64,
    /// The manifest names a later writer: it takes none from this one any more.
    shut_out: bool,
}

#[derive(Debug)]
struct Failure {
    attempt: u64,
    cause: String,
}

/// What a write has to wait for.
#[derive(Debug, Clone, Copy)]
pub(super) struct Ticket {
    /// The first of [`Progress::drains`] that can have taken it.
    drain: u64,
    /// [`Progress::attempts`] when it was made.
    attempts: u64,
}

impl Progress {
    /// For a write that has just gone into the memtable.
    pub(super) fn ticket(&self) -> Ticket {
        Ticket {
            drain: self.drains + 1,
            attempts: self.attempts,
        }
    }

    /// Returns which attempt it is, for [`Self::fail`].
    pub(super) fn begin(&mut self) -> u64 {
        self.attempts += 1;
        self.attempts
    }

    /// The rows of `drain` are about to be in a manifest.
    pub(super) fn offer(&mut self, drain: u64) {
        self.offered = self.offered.max(drain);
    }

    pub(super) fn publish(&mut self, drain: u64) {
        self.published = self.published.max(drain);
    }

    pub(super) fn shut_out(&mut self) {
        self.shut_out = true;
    }

    pub(super) fn fail(&mut self, attempt: u64, error: &anyhow::Error) {
        // It was left halfway, and the one after it says how things are.
        if attempt != self.attempts {
            return;
        }
        self.failures += 1;
        self.failure = Some(Failure {
            attempt,
            cause: format!("{error:#}"),
        });
    }

    pub(super) fn is_published(&self, ticket: Ticket) -> bool {
        self.published >= ticket.drain
    }

    /// Why the last flush failed, if it began after the write and so was its flush too.
    /// Without this, each of the writes waiting on a store that doesn't answer would wait
    /// for all the ones before it to try again.
    pub(super) fn failure_of(&self, ticket: Ticket) -> Option<anyhow::Error> {
        let failure = self.failure.as_ref()?;
        (failure.attempt > ticket.attempts).then(|| anyhow::anyhow!("{}", failure.cause))
    }

    /// For a write that waits for a flush, whichever it is, to have room: [`Self::failure_since`]
    /// tells whether it has failed.
    pub(super) fn failures(&self) -> u64 {
        self.failures
    }

    /// Why the last flush failed, if there were `failures` before it did.
    pub(super) fn failure_since(&self, failures: u64) -> Option<anyhow::Error> {
        let last = self.failure.as_ref().filter(|last| last.attempt == self.attempts)?;
        (self.failures > failures).then(|| anyhow::anyhow!("{}", last.cause))
    }

    /// `cause` as the answer to a write that is in the log and that no flush is known to
    /// have published.
    pub(super) fn unpublished(&self, root: &str, ticket: Ticket, cause: anyhow::Error) -> anyhow::Error {
        if self.shut_out && self.offered < ticket.drain {
            return ErrorKind::Conflict.context(
                cause,
                format!(
                    "{root}: the write was not published and won't be: another writer has the table. It is only in \
                     this one's local log, where Table::read_log finds it"
                ),
            );
        }
        let what_next = if self.shut_out {
            "another writer has the table since, so if it wasn't published before that, it won't be"
        } else {
            "a later write or flush may still publish it"
        };
        ErrorKind::Unconfirmed.context(
            cause,
            format!("{root}: the write is in the local log and isn't known to be in the bucket; {what_next}"),
        )
    }
}
