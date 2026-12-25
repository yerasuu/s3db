//! The writes still queued in a spool (see [`crate::spool`]). They aren't in the bucket
//! yet, so going over it doesn't find them, but they may be sealed under any key.

use super::stored;
use crate::backend::Backend;
use crate::spool::{Counts, Queued};
use anyhow::Result;
use std::path::PathBuf;

/// What the spool under `backend` owes the store at keys that start with `prefix`.
pub(super) async fn look(backend: &dyn Backend, prefix: &str) -> Result<Queued> {
    look_for(backend, &|key, _body| key.starts_with(prefix)).await
}

/// Whether a write is in a format this release reads but no longer writes, which it
/// will bring to the bucket.
pub(super) fn is_older(key: &str, body: &[u8]) -> bool {
    !stored::in_current_format(key, body)
}

/// The files with a write queued in an older format, or that can't be read.
pub(crate) async fn in_older_formats(backend: &dyn Backend) -> Result<Vec<PathBuf>> {
    Ok(look_for(backend, &is_older).await?.files)
}

/// What the spool under `backend` owes the store that `counts` accepts.
pub(super) async fn look_for(backend: &dyn Backend, counts: Counts<'_>) -> Result<Queued> {
    let Some(spool) = backend.as_spool() else {
        return Ok(Queued::default());
    };
    let queued = spool.queued(counts).await?;
    if !queued.not_seen.is_empty() {
        tracing::warn!(target: "s3db::key_rotation", files = queued.not_seen.len(), "spool files in use or just modified weren't checked for queued writes");
    }
    Ok(queued)
}

/// Refuses to forget `key_id` over any write, which may be sealed under it.
pub(super) fn ensure_empty(writes: usize, files: &[PathBuf], key_id: &str) -> Result<()> {
    if let Some(path) = files.first() {
        crate::error::fail!(
            Conflict,
            "refusing to forget {key_id}: at least {} writes are still queued in its spool, in {} files ({}, for \
             one). Deliver them with SpooledBackend::recover_pending, then run reencrypt; a file that can't be \
             read has to be moved elsewhere. forget_key_unchecked skips this check",
            writes,
            files.len(),
            path.display()
        );
    }
    Ok(())
}
