//! A client for each runtime that uses the store.
//!
//! The connections of a client are driven by tasks of the runtime that opened them, and it hands them to
//! whoever asks next. If nobody drives that runtime any more they look open and send nothing, so a request of
//! another one would wait for as long as its timeout, once for each of them.

use aws_sdk_s3::{Client, Config};
use lru::LruCache;
use std::num::NonZeroUsize;
use std::sync::{Mutex, PoisonError};
use tokio::runtime::{Handle, Id};

/// The runtimes that used the store last. Another one only has to open its connections again.
const MAX_CLIENTS: NonZeroUsize = NonZeroUsize::new(16).unwrap();

pub(super) struct Clients {
    config: Config,
    /// Without a runtime no request gets anywhere, but that is for the client to say.
    by_runtime: Mutex<LruCache<Option<Id>, Client>>,
}

impl Clients {
    pub(super) fn new(config: Config) -> Self {
        Clients {
            config,
            by_runtime: Mutex::new(LruCache::new(MAX_CLIENTS)),
        }
    }

    pub(super) fn config(&self) -> &Config {
        &self.config
    }

    /// The one of the runtime that this is called from.
    pub(super) fn here(&self) -> Client {
        let runtime = Handle::try_current().ok().map(|handle| handle.id());
        let mut clients = self.by_runtime.lock().unwrap_or_else(PoisonError::into_inner);
        clients
            .get_or_insert(runtime, || Client::from_conf(self.config.clone()))
            .clone()
    }
}
