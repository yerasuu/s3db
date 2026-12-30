//! A client for each runtime that uses the store.
//!
//! The connections of a client are driven by tasks of the runtime that opened them, and it hands them to
//! whoever asks next. If nobody drives that runtime any more they look open and send nothing, so a request of
//! another one would wait for as long as its timeout, once for each of them.

use super::resolver;
use aws_sdk_s3::{Client, Config};
use lru::LruCache;
use std::num::NonZeroUsize;
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};
use tokio::runtime::{Handle, Id};

/// Far more runtimes than use a store at once, even with one for each thread: with one more than this in turns,
/// each request would open a connection. It is for a program that starts a runtime for each call: a client takes up
/// some 100 KiB.
const MAX_CLIENTS: NonZeroUsize = NonZeroUsize::new(512).unwrap();
/// How long one is kept without any use. The client closes a connection that is idle for as long, so by then
/// there is none left to save.
const MAX_IDLE: Duration = Duration::from_secs(90);

pub(super) struct Clients {
    config: Config,
    /// Without a runtime no request gets anywhere, but that is for the client to say.
    by_runtime: Mutex<LruCache<Option<Id>, Used>>,
}

struct Used {
    client: Client,
    last: Instant,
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
        let mut unused = Vec::new();
        let mut clients = self.by_runtime.lock().unwrap_or_else(PoisonError::into_inner);
        let last = Instant::now();
        let client = if let Some(used) = clients.get_mut(&runtime) {
            used.last = last;
            used.client.clone()
        } else {
            // The connections are of the HTTP client, which a copy of the configuration would share.
            let config = self.config.to_builder().http_client(resolver::http_client()).build();
            let client = Client::from_conf(config);
            let used = Used {
                client: client.clone(),
                last,
            };
            unused.extend(clients.push(runtime, used));
            client
        };
        // In the order in which they were used, so it stops at the first one that is to be kept.
        while clients
            .peek_lru()
            .is_some_and(|(_, used)| last.duration_since(used.last) > MAX_IDLE)
        {
            unused.extend(clients.pop_lru());
        }
        drop(clients);
        // Only now, as it closes connections.
        drop(unused);
        client
    }
}
