//! Whether the clocks of this machine and of the store are right, and what to do about it.
//!
//! Ages and deadlines are shared by all that use a bucket, so one wrong clock deletes too early, or never. With the `s3`
//! and `r2` drivers this crate finds out from the answers of the store, goes by the right time instead, and logs an error
//! (target `s3db::clock`) about once a minute for as long as it lasts. [`status`] says the same to a health check.
//!
//! **Two clocks that differ don't say which is wrong.** AWS and R2 are believed. For any other endpoint, as a MinIO of your
//! own, set `time_servers` (see [`crate::S3Params::time_servers`]): without one, what is written gets the later time and what
//! is deleted for its age goes by the earlier, so that nothing goes too early.
//!
//! [`check()`] finds what a clock that was ahead has stored already, and [`repair()`] corrects it. Neither runs by itself.
//! What one that was behind has stored proves nothing, so for that they have to be told of it: [`WrongClock`].
//!
//! All of it is UTC, and the time zone of the machine changes nothing.
//!
//! Nothing here sets a clock. `s3db-inspect clock --set` does, if it may.

mod repair;
mod stated;

use crate::backend::Backend;
use crate::error::ErrorKind;
use crate::store_clock;
use anyhow::Result;
use std::time::SystemTime;

pub use crate::store_clock::{ClockStatus, ClockVerdict};
pub use repair::{LeftTime, RepairOptions, RepairReport, SkewedTime, TimeOf, WhyLeft, check, repair};
pub use stated::{ClockOffset, WrongClock};

/// What is known of the clocks from the requests made so far, without making any: cheap enough for every health check.
///
/// It is not known yet, [`ClockVerdict::Unknown`], for a backend that has made no request, and never with the `local`
/// engines and backends from outside this crate that don't forward [`Backend::max_list_bytes`].
///
/// Restarting the process doesn't put a clock right, so a liveness check shouldn't fail for it.
pub fn status(backend: &dyn Backend) -> ClockStatus {
    store_clock::status(backend)
}

/// [`status`], once the store and the time servers have been asked for the time, if they haven't said it. It takes
/// two requests and a few seconds at most, and doesn't fail: what doesn't answer isn't in it.
pub async fn learn(backend: &dyn Backend) -> ClockStatus {
    store_clock::learn(backend).await
}

/// The time, if two clocks that don't depend on each other agree on it: that of AWS or R2, or a time server and any other
/// clock (the store's, this machine's or another time server's). It asks as [`learn`] does.
///
/// # Errors
///
/// [`ErrorKind::Config`] if there aren't two that agree, with what each of them says.
pub async fn proven_time(backend: &dyn Backend) -> Result<SystemTime> {
    match store_clock::proven_now(backend).await {
        Some(time) => Ok(time),
        None => Err(ErrorKind::Config.tag(anyhow::anyhow!(
            "no two clocks that don't depend on each other say the same time, so none can be trusted. Set `time_servers` in \
             the configuration of the store, two if the store runs on this very machine. For now: {}",
            store_clock::status(backend)
        ))),
    }
}
