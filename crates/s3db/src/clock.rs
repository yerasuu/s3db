//! The one reading of the wall clock every timestamp in this crate comes from.

use std::time::{SystemTime, UNIX_EPOCH};

/// Milliseconds since the Unix epoch. A clock set before it reads as `0`
/// instead of panicking: ages are computed with saturating subtraction, so a
/// sweep running on such a clock finds nothing old enough to remove.
pub(crate) fn now_ms() -> u64 {
    to_ms(SystemTime::now())
}

/// The last whole millisecond since the Unix epoch at `time`, `0` before it.
pub(crate) fn to_ms(time: SystemTime) -> u64 {
    time.duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX))
}
