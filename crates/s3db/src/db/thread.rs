//! Work that keeps a processor busy for too long for the thread of a runtime, in threads of its own.
//!
//! Not in those that a runtime has for what blocks: callers may have taken them all, waiting there for
//! this very work, and it would never start.
//!
//! A clock that is paused doesn't wait for them, so work with a timeout is better done in parts.

use anyhow::{Context, Result};
use std::sync::Arc;
use tokio::sync::oneshot;

/// What `work` returns. Whoever leaves before it ends doesn't stop it, so it can't have any effect but
/// its result, which is dropped then.
///
/// # Errors
///
/// Only if it panics.
pub(super) async fn computed<T: Send + 'static>(work: impl Fn() -> T + Send + Sync + 'static) -> Result<T> {
    let (sender, result) = oneshot::channel();
    let work = Arc::new(work);
    let started = {
        let work = Arc::clone(&work);
        let thread = std::thread::Builder::new().name("s3db-seal".to_string());
        thread.spawn(move || {
            // Nobody may be left to take it.
            let _ = sender.send(work());
        })
    };
    if let Err(error) = started {
        // Late is better than never: a write shouldn't fail because the system has no threads left.
        tracing::warn!(target: "s3db::db", %error, "no thread to seal in, so it is done in that of the caller");
        return Ok(work());
    }
    // What it holds may be large, and is dropped in the thread as soon as it isn't needed.
    drop(work);
    result.await.context("the thread panicked")
}
