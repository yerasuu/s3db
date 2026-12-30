//! The writes still queued in a spool (see [`crate::spool`]). They aren't in the bucket
//! yet, so going over it doesn't find them, but they may be sealed under any key.

use super::stored;
use crate::backend::Backend;
use crate::spool::{Counts, Queued};
use anyhow::Result;
use std::sync::Arc;

/// What the spool under `backend` owes the store at keys that start with `prefix`.
pub(super) async fn look(backend: &dyn Backend, prefix: &str) -> Result<Queued> {
    let prefix = prefix.to_string();
    let counts: Counts = Arc::new(move |key, _body| key.starts_with(&prefix));
    look_for(backend, &counts).await
}

/// Accepts the writes in a format this release reads but no longer writes, which they
/// will bring to the bucket.
pub(super) fn older() -> Counts {
    Arc::new(|key, body| !stored::in_current_format(key, body))
}

/// What is queued in an older format.
pub(crate) async fn in_older_formats(backend: &dyn Backend) -> Result<Queued> {
    look_for(backend, &older()).await
}

/// What the spool under `backend` owes the store that `counts` accepts.
pub(super) async fn look_for(backend: &dyn Backend, counts: &Counts) -> Result<Queued> {
    match backend.as_spool() {
        Some(spool) => spool.queued(counts).await,
        None => Ok(Queued::default()),
    }
}

/// Refuses to forget `key_id` over any write, which may be sealed under it, and over any
/// file that may hold one.
pub(super) async fn ensure_empty(backend: &dyn Backend, key_id: &str) -> Result<()> {
    let queued = look(backend, "").await?;
    if let Some(path) = queued.files.kept().first() {
        crate::error::fail!(
            Conflict,
            "refusing to forget {key_id}: at least {} writes are still queued in its spool, in {} files ({}, for \
             one). Deliver them with SpooledBackend::recover_pending, then run reencrypt; a file that can't be \
             read has to be moved elsewhere. forget_key_unchecked skips this check",
            queued.writes,
            queued.files.total(),
            path.display()
        );
    }
    if let Some(path) = queued.not_seen.kept().first() {
        crate::error::fail!(
            Conflict,
            "refusing to forget {key_id}: {} files of its spool are in use by another backend or changed less than \
             a minute ago ({}, for one), so nothing tells whether they hold writes that need it. Stop whoever has \
             them open, wait a minute and try again. forget_key_unchecked skips this check",
            queued.not_seen.total(),
            path.display()
        );
    }
    Ok(())
}
