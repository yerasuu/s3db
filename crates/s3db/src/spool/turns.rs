//! Whose turn it is at a key: the sweeps that deliver a queued write to it, or the removals of it.
//!
//! The claims of the queued writes tell the same of this instance's own file, but nobody knows what the file of a
//! process that is gone holds until a sweep adopts it. Its delivery could then land after a removal that had said that
//! the key was gone. Knowing of the request alone isn't enough: before it, a sweep finds out that nothing newer happened
//! to the key, and a removal that began and ended after that would go unseen.
//!
//! So a removal keeps new deliveries out until it ends, and waits for those that had begun. A delivery never waits: it is
//! left for the next sweep. That way no two of them can wait for each other, and nobody waits over any other key.

use super::pulse::{self, Pulse};
use super::sending::Kind;
use super::{Claims, PendingWrite, WriteSpool};
use anyhow::Result;
use std::collections::HashSet;
use std::sync::{Arc, PoisonError};

/// What has a turn now.
#[derive(Default)]
pub(super) struct Turns {
    deliveries: Vec<Arc<Delivery>>,
    /// Any number of them at a key: they don't get in each other's way.
    removals: Vec<Arc<Doomed>>,
}

struct Delivery {
    key: String,
    kind: Kind,
    /// Of the sweep, or of the task that goes on with what it sent.
    pulse: Arc<Pulse>,
}

/// What a removal is to leave without a value.
pub(super) enum Doomed {
    Keys(Arc<HashSet<String>>),
    /// All there is under a prefix.
    Under(String),
}

impl Doomed {
    fn has(&self, key: &str) -> bool {
        match self {
            Doomed::Keys(keys) => keys.contains(key),
            Doomed::Under(prefix) => key.starts_with(prefix),
        }
    }

    /// Whether `delivery` has to end first. A listing shows what is there to be replaced, and the delete of that key
    /// waits for its replacement.
    fn waits_for(&self, delivery: &Delivery) -> bool {
        self.has(&delivery.key) && (matches!(self, Doomed::Keys(_)) || delivery.kind.may_create())
    }
}

/// The turn of a delivery, until it is dropped. What was sent has a share of it, as it goes on after the sweep.
pub(super) struct DeliveryTurn {
    claims: Arc<Claims>,
    delivery: Arc<Delivery>,
}

impl Drop for DeliveryTurn {
    fn drop(&mut self) {
        let mut turns = self.claims.turns.lock().unwrap_or_else(PoisonError::into_inner);
        turns.deliveries.retain(|other| !Arc::ptr_eq(other, &self.delivery));
        drop(turns);
        self.claims.released.notify_waiters();
    }
}

/// The turn of a removal, until it is dropped.
pub(super) struct RemovalTurn {
    claims: Arc<Claims>,
    doomed: Arc<Doomed>,
}

impl Drop for RemovalTurn {
    // Nobody is told, as no delivery waits for it.
    fn drop(&mut self) {
        let mut turns = self.claims.turns.lock().unwrap_or_else(PoisonError::into_inner);
        turns.removals.retain(|other| !Arc::ptr_eq(other, &self.doomed));
    }
}

impl WriteSpool {
    /// `None` while the key of `pending` is being removed.
    pub(super) fn delivery_turn(&self, pending: &PendingWrite) -> Option<Arc<DeliveryTurn>> {
        let mut turns = self.claims.turns.lock().unwrap_or_else(PoisonError::into_inner);
        if turns.removals.iter().any(|doomed| doomed.has(&pending.key)) {
            return None;
        }
        let delivery = Arc::new(Delivery {
            key: pending.key.clone(),
            kind: Kind::of_put(pending.expected_etag.as_deref()),
            pulse: pulse::current(),
        });
        turns.deliveries.push(Arc::clone(&delivery));
        Some(Arc::new(DeliveryTurn {
            claims: Arc::clone(&self.claims),
            delivery,
        }))
    }

    /// Lets no delivery of what is `doomed` begin, and waits for those that had. Fails if nobody goes on with one.
    pub(super) async fn removal_turn(&self, doomed: Doomed) -> Result<RemovalTurn> {
        let doomed = Arc::new(doomed);
        {
            let mut turns = self.claims.turns.lock().unwrap_or_else(PoisonError::into_inner);
            turns.removals.push(Arc::clone(&doomed));
        }
        let turn = RemovalTurn {
            claims: Arc::clone(&self.claims),
            doomed,
        };
        self.ended(|| self.delivery_before(|delivery| turn.doomed.waits_for(delivery)))
            .await?;
        Ok(turn)
    }

    fn delivery_before(&self, is_awaited: impl Fn(&Delivery) -> bool) -> Option<Arc<Pulse>> {
        let turns = self.claims.turns.lock().unwrap_or_else(PoisonError::into_inner);
        let found = turns.deliveries.iter().find(|delivery| is_awaited(delivery))?;
        Some(Arc::clone(&found.pulse))
    }

    /// Whether a queued creation of `key` is being delivered.
    pub(super) fn is_being_created(&self, key: &str) -> bool {
        self.delivery_before(|delivery| delivery.key == key && delivery.kind.may_create())
            .is_some()
    }

    /// Waits until there is none of [`Self::is_being_created`]. Fails if nobody goes on with one.
    pub(super) async fn creation_delivered(&self, key: &str) -> Result<()> {
        self.ended(|| self.delivery_before(|delivery| delivery.key == key && delivery.kind.may_create()))
            .await
    }

    /// [`Self::creation_delivered`] for the keys under `prefix`.
    pub(super) async fn creations_delivered(&self, prefix: &str) -> Result<()> {
        self.ended(|| self.delivery_before(|delivery| delivery.key.starts_with(prefix) && delivery.kind.may_create()))
            .await
    }

    /// The keys under `prefix` that a queued creation is being delivered to.
    pub(super) fn being_created_under(&self, prefix: &str) -> Vec<String> {
        let turns = self.claims.turns.lock().unwrap_or_else(PoisonError::into_inner);
        let creations = turns.deliveries.iter().filter(|delivery| delivery.kind.may_create());
        let under = creations.filter(|delivery| delivery.key.starts_with(prefix));
        under.map(|delivery| delivery.key.clone()).collect()
    }
}
