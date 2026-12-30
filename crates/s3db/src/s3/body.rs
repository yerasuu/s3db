//! Takes the body of an answer into memory, up to a limit.

use anyhow::{Context, Result};
use aws_sdk_s3::primitives::ByteStream;
use aws_smithy_checksums::body::validate;

/// `None` if there are more than `limit` bytes. As few more as arrive together are read then, or none if the server
/// says so in `declared`, which it may leave out or get wrong. The rest stays unread: the connection is closed.
pub(super) async fn up_to(limit: u64, mut body: ByteStream, declared: Option<i64>) -> Result<Option<Vec<u8>>> {
    let declared = declared.and_then(|len| u64::try_from(len).ok());
    if declared.is_some_and(|len| len > limit) {
        return Ok(None);
    }
    let mut taken = Vec::new();
    // Exact, since callers keep what they read, in caches too. A failure to allocate is an error and not the end of
    // the process.
    let exact = declared.unwrap_or(0).try_into().unwrap_or(usize::MAX);
    taken.try_reserve_exact(exact).context("no memory for it")?;
    while let Some(chunk) = body.next().await {
        let chunk = chunk?;
        if (taken.len() as u64).saturating_add(chunk.len() as u64) > limit {
            return Ok(None);
        }
        taken.try_reserve(chunk.len()).context("no memory for it")?;
        taken.extend_from_slice(&chunk);
    }
    taken.shrink_to_fit();
    Ok(Some(taken))
}

/// Whether `error`, of reading a body, is the one that the SDK ends it with if it doesn't have the checksum that the
/// store gave along with it.
pub(super) fn is_damaged(error: &(dyn std::error::Error + 'static)) -> bool {
    std::iter::successors(Some(error), |error| error.source()).any(|error| error.is::<validate::Error>())
}
