//! The wall clock of this machine.

use std::time::{SystemTime, UNIX_EPOCH};

/// Milliseconds since the Unix epoch, only to be compared with another reading of this in the same process. Whatever is
/// stored, or compared with what is, goes by [`crate::store_clock`]: this clock may be wrong. One set before 1970 reads as
/// `0` instead of panicking: ages are computed with saturating subtraction, so none is found old by it.
pub(crate) fn now_ms() -> u64 {
    to_ms(SystemTime::now())
}

/// The last whole millisecond since the Unix epoch at `time`, `0` before it.
pub(crate) fn to_ms(time: SystemTime) -> u64 {
    time.duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX))
}
