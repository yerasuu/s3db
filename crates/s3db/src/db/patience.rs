//! How long to insist with a store that fails: section 5.7 of `docs/s3db-commit-log.md`.

use crate::backend::is_permanent;
use crate::error::ErrorKind;
use crate::resilience::full_jitter_backoff;
use anyhow::{Context, Result};
use std::time::Duration;

pub(super) const MAX_TURNS: u32 = 8;
const BASE_BACKOFF: Duration = Duration::from_millis(50);
/// 3.2 s at most: a store that limits the rate needs long waits, and one that is back
/// shouldn't be left waiting.
const MAX_DOUBLINGS: u32 = 6;

/// How long a request may take before it counts as one without an answer. The drivers of this
/// crate have shorter limits, so this is for one that never answers, which would hold every later
/// commit of the handle.
const REQUEST_LIMIT: Duration = Duration::from_secs(5 * 60);
/// On top of it, for the body: a slow upload that is cut short would start again from nothing.
/// As slow as the S3 driver allows for.
const MIN_UPLOAD_BYTES_PER_SEC: u64 = 16 * 1024;

/// The answer of `request`, which sends `body_len` bytes.
pub(super) async fn answered<T>(request: impl Future<Output = Result<T>>, body_len: usize) -> Result<T> {
    let upload = Duration::from_secs(body_len as u64 / MIN_UPLOAD_BYTES_PER_SEC);
    let answer = tokio::time::timeout(REQUEST_LIMIT + upload, request).await;
    answer.context("the store never answered")?
}

/// Waits before trying again, longer the more waits there were `before`.
pub(super) async fn pause(before: u32) {
    tokio::time::sleep(full_jitter_backoff(BASE_BACKOFF, before.min(MAX_DOUBLINGS))).await;
}

/// The answer of `read`, which changes nothing and is repeated while the store fails.
pub(super) async fn insist<T, F: Future<Output = Result<T>>>(what: &str, read: impl Fn() -> F) -> Result<T> {
    let mut turn = 0;
    loop {
        let error = match read().await {
            Ok(answer) => return Ok(answer),
            Err(error) if is_definitive(&error) => return Err(error),
            Err(error) => error,
        };
        turn += 1;
        if turn == MAX_TURNS {
            return Err(gave_up(error, what));
        }
        pause(turn - 1).await;
    }
}

pub(super) fn gave_up(error: anyhow::Error, what: &str) -> anyhow::Error {
    ErrorKind::Unconfirmed.context(error, format!("gave up on {what} after {MAX_TURNS} attempts"))
}

/// Whether another turn would end the same way. The classes left out are those of a store
/// that didn't answer, or that may answer something else later.
pub(super) fn is_definitive(error: &anyhow::Error) -> bool {
    let kind = ErrorKind::of(error);
    is_permanent(error)
        || matches!(
            kind,
            ErrorKind::InvalidInput | ErrorKind::Config | ErrorKind::NotFound | ErrorKind::Refused | ErrorKind::Corrupt
        )
}
