//! What is queued in a [`crate::SpooledBackend`] for a key that is being removed.
//!
//! A delete that the store carries out also drops what was queued for its key before it. But most removals read the key
//! first, and send no delete if nothing is there: then only this tells them that a queued write could still create it.
//! They get to it by [`before_removing_key`], whose answer has to be dealt with.
//!
//! It isn't dropped by that read itself: the removal may still fail, or be only of the value of one holder, and what was
//! accepted isn't lost to either.
//!
//! As with [`crate::backend::before_removing`], a decorator from outside this crate that runs the call in another task
//! hides this from the spool under it.

use crate::backend::{Backend, Cas, before_removing};
use crate::spool::Wanted;
use anyhow::Result;
use std::cell::RefCell;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;

/// The keys under `prefix` with a `wanted` write that any process has queued and that may still be delivered. For whoever
/// goes by a listing, and has to know what is about to be there. Asked before that listing: what is delivered in between
/// is in it then.
pub(crate) async fn queued_under(backend: &dyn Backend, prefix: &str, wanted: Wanted) -> Result<BTreeSet<String>> {
    match backend.as_spool() {
        Some(spool) => spool.queued_under(prefix, wanted).await,
        None => Ok(BTreeSet::new()),
    }
}

/// Whether any process has a write of `key` queued that may still be delivered, whatever is at the key now. Asked before
/// reading it, as [`queued_under`].
pub(crate) async fn is_queued(backend: &dyn Backend, key: &str) -> Result<bool> {
    match backend.as_spool() {
        Some(spool) => spool.is_queued(key).await,
        None => Ok(false),
    }
}

/// What a spool is asked to tell of what it has queued for the keys that are read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Look {
    /// Only whether there is any, of any process.
    ForAny,
    /// The writes themselves, for a removal that depends on the value.
    AtValues,
    /// The SHA-256 of the body of each, to know them again later.
    AtDigests,
}

/// A queued write.
pub(crate) struct QueuedWrite {
    pub(crate) op_id: String,
    pub(crate) body: Vec<u8>,
}

/// Which of the queued writes of a key to drop.
#[derive(Debug, Clone)]
pub(crate) enum Which {
    /// All that were queued before.
    All,
    /// Those with these op ids.
    These(Arc<HashSet<String>>),
}

tokio::task_local! {
    /// Set while [`noticing_queued`] reads, with what is noticed.
    static NOTICED: (Look, RefCell<QueuedAt>);
    /// Set while a key is read by [`QueuedAt::drop_all`] or [`QueuedAt::drop_these`].
    static DROPPING: Which;
}

/// The keys that a read found nothing at, but that have something queued.
#[derive(Default)]
#[must_use = "what is queued can still create the key"]
pub(crate) struct QueuedAt {
    keys: Vec<String>,
    /// Only with [`Look::AtValues`].
    writes: Vec<QueuedWrite>,
    /// Only with [`Look::AtDigests`], by op id.
    digests: HashMap<String, String>,
}

impl QueuedAt {
    pub(crate) fn is_empty(&self) -> bool {
        self.keys.is_empty()
    }

    /// The digests, for whoever asked for them.
    pub(crate) fn digests(&self) -> Vec<String> {
        self.digests.values().cloned().collect()
    }

    /// The op ids of the writes with one of `digests`.
    pub(crate) fn with_digests(&self, digests: &[String]) -> HashSet<String> {
        let found = self.digests.iter().filter(|(_, digest)| digests.contains(digest));
        found.map(|(op_id, _)| op_id.clone()).collect()
    }

    /// The writes, for whoever asked for them.
    pub(crate) fn writes(&self) -> &[QueuedWrite] {
        &self.writes
    }

    /// Drops everything that was queued for these keys, as a delete of each one does. Nothing is asked of the store if
    /// that is nothing.
    ///
    /// [`Cas::Conflict`] if one of them has a value by now, such as one of those writes, delivered meanwhile. It stays, with
    /// what is queued for that key: the removal has to look again.
    ///
    /// # Errors
    ///
    /// [`crate::ErrorKind::Unconfirmed`] if the queue couldn't be changed: the keys could still be created.
    pub(crate) async fn drop_all(&self, backend: &dyn Backend) -> Result<Cas> {
        self.drop_which(backend, Which::All).await
    }

    /// [`Self::drop_all`] only for the writes with one of `op_ids`.
    pub(crate) async fn drop_these(&self, backend: &dyn Backend, op_ids: HashSet<String>) -> Result<Cas> {
        self.drop_which(backend, Which::These(Arc::new(op_ids))).await
    }

    async fn drop_which(&self, backend: &dyn Backend, which: Which) -> Result<Cas> {
        let mut dropped = Cas::Ok;
        for key in &self.keys {
            let read = before_removing(backend.get_uncached(key));
            if DROPPING.scope(which.clone(), read).await?.1.is_some() {
                dropped = Cas::Conflict;
            }
        }
        Ok(dropped)
    }
}

/// [`before_removing`] for the read of a key that `enqueue` takes, or of several, and what is queued for those that have
/// nothing. If the caller goes on to say that they are gone, that has to be dropped.
pub(crate) async fn before_removing_key<F: Future>(look: Look, read: F) -> (F::Output, QueuedAt) {
    noticing_queued(look, before_removing(read)).await
}

/// Runs `read`, and says what is queued for the keys that it finds nothing at.
pub(crate) async fn noticing_queued<F: Future>(look: Look, read: F) -> (F::Output, QueuedAt) {
    NOTICED
        .scope((look, RefCell::default()), async {
            let found = read.await;
            (found, NOTICED.with(|(_, noticed)| noticed.take()))
        })
        .await
}

/// What the read being run is to tell of what is queued, if it comes from [`noticing_queued`].
pub(crate) fn looks_for_queued() -> Option<Look> {
    NOTICED.try_with(|(look, _)| *look).ok()
}

/// Tells [`noticing_queued`] that `key` has nothing in the store but something queued.
pub(crate) fn notice_queued(key: &str, writes: Vec<QueuedWrite>, digests: HashMap<String, String>) {
    // Nobody is listening for any other read.
    let _ = NOTICED.try_with(|(_, noticed)| {
        let mut noticed = noticed.borrow_mut();
        // A read may look at a key twice, and what it saw last counts.
        if !noticed.keys.iter().any(|other| other == key) {
            noticed.keys.push(key.to_string());
        }
        noticed.digests.extend(digests);
        let known: HashSet<String> = noticed.writes.iter().map(|write| write.op_id.clone()).collect();
        noticed
            .writes
            .extend(writes.into_iter().filter(|write| !known.contains(&write.op_id)));
    });
}

/// What to drop of what is queued for the key being read, if the read comes from [`QueuedAt`].
pub(crate) fn dropping() -> Option<Which> {
    DROPPING.try_with(Which::clone).ok()
}
