//! For how long a request that nobody has the answer of may still be carried out by the store.

use std::time::{Duration, Instant};

/// S3 and R2 take a request until their clock is 15 minutes past the time it was signed with, which was before. That
/// time is of this machine's clock, which may be as much ahead as they allow, another 15 minutes. One that got there in
/// time doesn't take as long as the minute on top.
pub(crate) const MAY_STILL_LAND: Duration = Duration::from_secs(31 * 60);

/// For how long a request that was given up `at` that moment may still land. `None` if it can't any more.
pub(crate) fn time_left(at: Instant) -> Option<Duration> {
    MAY_STILL_LAND.checked_sub(at.elapsed())
}
