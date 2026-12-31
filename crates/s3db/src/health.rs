//! A health check that actually reaches the backend, every time -- as
//! opposed to one that could be answered from memory. If a caller builds
//! [`HealthProbe`] around a [`Backend`] that includes
//! [`crate::cache::CachedBackend`] (or any other decorator that can answer
//! `get` without touching the network), `ready()` ends up measuring "do I
//! have a copy of this in RAM", not "can I reach the backend right now" --
//! exactly backwards from what a health check feeding an orchestrator's
//! restart/routing decisions needs. This type doesn't build its own
//! decorator stack (this crate doesn't own the driver construction its
//! caller does), it just documents the one rule a caller building the probe
//! backend has to follow: no response-caching layer anywhere in it. That rules
//! out the stack [`crate::resilience::build_resilient_backend`] returns, which
//! always caches. Retry and metrics layers are fine to keep. A throttle layer
//! is too, but its circuit breaker, while open, fails the probe without
//! reaching the backend.

use crate::backend::Backend;
use crate::clock_skew::{self, ClockStatus};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

const HEALTH_PING_KEY: &str = ".conf/health-ping.json";

/// `probe_backend` must be built without any response-caching decorator
/// (see this module's doc comment) -- everything else about it (which
/// driver, whether it shares retry/throttle/metrics layers with the app's
/// main backend) is up to the caller.
pub struct HealthProbe {
    probe_backend: Arc<dyn Backend>,
    last_ready: AtomicBool,
}

impl std::fmt::Debug for HealthProbe {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HealthProbe")
            .field("last_ready", &self.last_ready.load(Ordering::Relaxed))
            .finish()
    }
}

impl HealthProbe {
    pub fn new(probe_backend: Arc<dyn Backend>) -> Self {
        HealthProbe {
            probe_backend,
            last_ready: AtomicBool::new(false),
        }
    }

    /// Does a `get` on the probe backend right now. `true` if it
    /// succeeds (the key doesn't need to exist -- a clean "not found" still
    /// proves the backend answered); `false` on any error. Updates
    /// [`Self::last_ready`] as a side effect, so a caller polling this
    /// periodically can also expose the last-known state cheaply between
    /// checks without re-probing.
    pub async fn ready(&self) -> bool {
        let ok = self.probe_backend.get(HEALTH_PING_KEY).await.is_ok();
        self.last_ready.store(ok, Ordering::Relaxed);
        ok
    }

    /// The outcome of the most recent [`Self::ready`] call, without
    /// probing again -- `false` if [`Self::ready`] has never been called.
    pub fn last_ready(&self) -> bool {
        self.last_ready.load(Ordering::Relaxed)
    }

    /// Whether the clocks of this machine and of the store are right, from what [`Self::ready`] and any other request of
    /// the probe backend has heard, without another one: see [`clock_skew::status`]. It has no part in [`Self::ready`],
    /// since this crate goes on working with a wrong clock, and a restart doesn't put it right.
    pub fn clock(&self) -> ClockStatus {
        clock_skew::status(self.probe_backend.as_ref())
    }
}
