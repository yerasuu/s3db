//! What somebody who knows it says of a clock that was wrong, where nothing that is stored proves it.

use crate::clock::to_ms;
use crate::store_clock::TOLERATED_MS;
use anyhow::Result;
use std::time::{Duration, SystemTime};

/// More than this is a unit that was mistaken for another sooner than a clock.
const MAX_OFF: Duration = Duration::from_secs(366 * 24 * 60 * 60);

/// Which way a clock was wrong, and by how much.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClockOffset {
    /// It said a later time than it was.
    Ahead(Duration),
    /// It said an earlier one.
    Behind(Duration),
}

/// How a clock that wrote to the bucket was wrong and when, by what you know of it, for
/// [`RepairOptions::with_wrong_clock`](super::RepairOptions::with_wrong_clock).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WrongClock {
    is_behind: bool,
    off_ms: u64,
    from_ms: u64,
    to_ms: u64,
    has_unsaid_deadlines: bool,
}

/// What a [`WrongClock`] makes of a time that is earlier than when it was stored.
pub(super) enum Explained {
    /// It was this time.
    By(u64),
    /// It isn't of that clock.
    No,
    /// It was stored in the period, and is wrong by something else, if it is.
    OtherOffset,
    /// It may be of that clock, but it was stored again since.
    StoredSince,
}

impl WrongClock {
    /// A clock that was `offset` off **from `from` to `to`, by the right time**, both included.
    ///
    /// The period is compared with when the store says that it stored each record, so it has to be over, and it has to end
    /// before the clock was put right, or before that machine was updated to 0.9, which goes by the right time whatever its
    /// clock says. A [`SystemTime`] has no time zone: whoever turns a text into one has to know that of the text.
    ///
    /// # Errors
    ///
    /// [`ErrorKind::InvalidInput`](crate::ErrorKind::InvalidInput) for an offset of five minutes or less, which counts as
    /// right everywhere, or of more than 366 days, and for a period that doesn't end after it begins.
    pub fn new(offset: ClockOffset, from: SystemTime, to: SystemTime) -> Result<Self> {
        let (is_behind, off) = match offset {
            ClockOffset::Ahead(off) => (false, off),
            ClockOffset::Behind(off) => (true, off),
        };
        if off <= Duration::from_millis(TOLERATED_MS) || off > MAX_OFF {
            crate::error::fail!(
                InvalidInput,
                "a clock that was {} s off can't be corrected for: it has to be more than 5 minutes, and 366 days at most",
                off.as_secs()
            );
        }
        if from >= to {
            crate::error::fail!(
                InvalidInput,
                "the period in which a clock was wrong has to end after it begins"
            );
        }
        Ok(WrongClock {
            is_behind,
            off_ms: u64::try_from(off.as_millis()).unwrap_or(u64::MAX),
            from_ms: to_ms(from),
            to_ms: to_ms(to),
            has_unsaid_deadlines: false,
        })
    }

    /// Moves also the deadlines stored in the period that don't say what they were counted from: those of a release up to
    /// 0.8.1, and those given as a date with [`set_expiry`](crate::ttl::set_expiry).
    ///
    /// **Nothing that is stored can confirm that one of them is wrong**: all are moved, those that another machine
    /// with a right clock wrote in the period included, and dates that no clock had a part in.
    #[must_use]
    pub fn with_unsaid_deadlines(mut self) -> Self {
        self.has_unsaid_deadlines = true;
        self
    }

    pub(super) fn is_over_by(&self, now_ms: u64) -> bool {
        self.to_ms <= now_ms
    }

    /// The time that it was when that clock said `at_ms`.
    pub(super) fn right(&self, at_ms: u64) -> u64 {
        match self.is_behind {
            true => at_ms.saturating_add(self.off_ms),
            false => at_ms.saturating_sub(self.off_ms),
        }
    }

    /// By how much a time that is too early has to move, for one that [`Self::explain`] does.
    pub(super) fn off_ms(&self) -> u64 {
        self.off_ms
    }

    pub(super) fn covers(&self, stored_at_ms: u64) -> bool {
        (self.from_ms..=self.to_ms).contains(&stored_at_ms)
    }

    pub(super) fn moves_unsaid(&self, stored_at_ms: u64) -> bool {
        self.has_unsaid_deadlines && self.covers(stored_at_ms)
    }

    /// For a record that says `at_ms` and was stored later, at `stored_at_ms`.
    ///
    /// It is taken before the record is sent, so the right time is that of the store or little before. One that this clock
    /// doesn't bring there was written by another, or is a copy of an older record.
    pub(super) fn explain(&self, at_ms: u64, stored_at_ms: u64) -> Explained {
        let right_ms = self.right(at_ms);
        let is_from_before = right_ms.saturating_add(TOLERATED_MS) < self.from_ms;
        if self.covers(stored_at_ms) {
            if self.is_behind && right_ms.abs_diff(stored_at_ms) <= TOLERATED_MS {
                return Explained::By(right_ms.min(stored_at_ms));
            }
            return match is_from_before {
                true => Explained::No,
                false => Explained::OtherOffset,
            };
        }
        let is_from_after = right_ms > self.to_ms.saturating_add(TOLERATED_MS);
        match stored_at_ms > self.to_ms && !is_from_before && !is_from_after {
            true => Explained::StoredSince,
            false => Explained::No,
        }
    }
}
