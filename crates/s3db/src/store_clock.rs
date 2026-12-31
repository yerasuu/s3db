//! Keeps a sweep from deleting by the clock of a machine that runs ahead of the store's.
//!
//! What a sweep deletes for its age is gone for good, and by a clock that is a month ahead everything is a month older.
//! No request fails over it: the SDK signs with the time of the store once that turns one down. The store says its time
//! in the answer to the listing that every sweep starts with, so looking at it takes no request.
//!
//! A clock that is behind only deletes later.

use anyhow::Result;
use std::cell::Cell;
use std::future::Future;
use std::time::{Duration, SystemTime};

/// Clocks that are kept in time differ by far less, and the ages that sweeps go by are far longer. It is also more than
/// an answer takes to arrive.
const MAX_AHEAD: Duration = Duration::from_secs(5 * 60);

tokio::task_local! {
    /// Set while a sweep is listing by [`not_ahead`], to how far ahead of the store this machine was at most.
    static AHEAD: Cell<Duration>;
}

/// Runs `listing`, whose keys are to be deleted if they are old enough, and fails if this machine's clock can't tell that.
/// A store that doesn't say its time, as the local engines, is taken to agree.
///
/// Not a method of [`crate::Backend`]: a decorator from outside this crate wouldn't forward it. If one runs the call in
/// another task, nothing is noticed.
///
/// # Errors
///
/// [`crate::ErrorKind::Config`] for that, and those of `listing`.
pub(crate) async fn not_ahead<T>(listing: impl Future<Output = Result<T>>) -> Result<T> {
    let (listed, ahead) = AHEAD
        .scope(Cell::default(), async {
            let listed = listing.await;
            (listed, AHEAD.with(Cell::get))
        })
        .await;
    let listed = listed?;
    crate::error::check!(
        Config,
        ahead <= MAX_AHEAD,
        "the clock of this machine is {} seconds ahead of the store's, so what isn't old enough yet would be deleted \
         for its age: set the clock and run this again",
        ahead.as_secs()
    );
    Ok(listed)
}

/// Tells [`not_ahead`] the time of the store, for an answer that has just arrived.
pub(crate) fn notice(store: SystemTime) {
    // An error is a machine that is behind.
    let ahead = SystemTime::now().duration_since(store).unwrap_or_default();
    // Nobody is listening for any other listing.
    let _ = AHEAD.try_with(|most| most.set(most.get().max(ahead)));
}
