//! Whose turn it is to find out what an endpoint does.

use super::PROBE_WAIT;
use crate::permits::{Permit, Permits};
use crate::pulse::Pulse;
use std::sync::Arc;

/// One turn. It only saves requests: two that find out at once come to the same.
#[derive(Debug)]
pub(super) struct Probing(Permits);

impl Default for Probing {
    fn default() -> Self {
        Probing(Permits::new(1))
    }
}

impl Probing {
    /// The turn for the call that `pulse` follows, if nobody has it. Otherwise it waits for whoever does, unless nobody
    /// goes on with that one, and not for long. The answer may be known then. If it isn't, those who waited find it out
    /// side by side: one after another, their timeouts would add up while the endpoint is down.
    pub(super) async fn turn(&self, pulse: &Arc<Pulse>) -> Option<Permit> {
        let first = self.0.try_acquire(pulse);
        if first.is_none() {
            drop(tokio::time::timeout(PROBE_WAIT, self.0.acquire(pulse)).await);
        }
        first
    }
}
