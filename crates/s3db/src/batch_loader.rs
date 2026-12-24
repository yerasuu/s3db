//! Concurrent fan-out fetch of many keys at once, bounded by a
//! [`MemoryBudget`] -- the one place in this crate that owns "read N keys
//! without letting N become the concurrency". [`crate::collection::Collection::list_all`]
//! delegates here rather than keeping its own copy of the shape, so a
//! caller that already has a key list from somewhere else (an index
//! resolve, a batch API request) and a caller that wants every name in a
//! collection get the same bound from the same code.

use crate::backend::Backend;
use crate::cipher::Cipher;
use crate::payload::{MAX_OBJECT_BYTES, get_json, get_json_uncached};
use anyhow::{Context, Result};
use serde::de::DeserializeOwned;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::task::JoinSet;

/// Bounds [`BatchLoader`]'s fan-out concurrency by a memory budget instead
/// of a fixed constant: `max_buffer_bytes / MAX_OBJECT_BYTES` fetches (see
/// [`crate::payload::MAX_OBJECT_BYTES`]) run at once.
///
/// This bounds the fetches in flight, not the memory a load takes: the results
/// accumulate without limit until it returns. The size cap is also applied
/// when this crate writes an object, not when it reads one.
#[derive(Debug, Clone, Copy, serde::Serialize, serde::Deserialize)]
#[serde(default, deny_unknown_fields)]
#[non_exhaustive]
pub struct MemoryBudget {
    pub max_buffer_bytes: usize,
}

impl MemoryBudget {
    pub fn new(max_buffer_bytes: usize) -> Self {
        MemoryBudget { max_buffer_bytes }
    }

    pub fn max_concurrency(&self) -> usize {
        (self.max_buffer_bytes / MAX_OBJECT_BYTES).max(1)
    }
}

impl Default for MemoryBudget {
    fn default() -> Self {
        // 64 concurrent max-sized objects' worth -- a reasonable default
        // for a single request handler, not a hard ceiling on what a
        // caller can configure.
        MemoryBudget {
            max_buffer_bytes: 64 * MAX_OBJECT_BYTES,
        }
    }
}

pub struct BatchLoader {
    budget: MemoryBudget,
}

impl BatchLoader {
    pub fn new(budget: MemoryBudget) -> Self {
        BatchLoader { budget }
    }

    /// Fetches every key in `keys`, concurrently, bounded by
    /// [`MemoryBudget::max_concurrency`]. `Ok(None)` means the key doesn't
    /// exist -- exact parity with [`crate::collection::Collection::get`],
    /// unlike a signature that could only express "found" or "error" and
    /// would have to lie about which one a missing key is. `Err` is
    /// reserved for what's actually exceptional: a real backend/
    /// deserialization failure after this crate's own resilience layer (if
    /// any) already exhausted its retries.
    pub async fn load_many<T>(
        &self,
        backend: &Arc<dyn Backend>,
        cipher: &Arc<Cipher>,
        keys: impl IntoIterator<Item = String>,
    ) -> HashMap<String, Result<Option<T>>>
    where
        T: DeserializeOwned + Default + Send + 'static,
    {
        // Gathered before the first await so the future never holds the
        // caller's iterator, which needn't be `Send`.
        let mut keys = keys.into_iter().collect::<Vec<_>>().into_iter();
        let fetch = |key: String| {
            let backend = Arc::clone(backend);
            let cipher = Arc::clone(cipher);
            async move {
                let result = get_json::<T>(backend.as_ref(), &key, &cipher)
                    .await
                    .map(|(value, etag)| etag.is_some().then_some(value));
                (key, result)
            }
        };
        // Bounds the tasks themselves, not just the fetches: a task per key
        // costs memory in proportion to the list, whatever the budget says.
        let mut set = JoinSet::new();
        for key in keys.by_ref().take(self.budget.max_concurrency()) {
            set.spawn(fetch(key));
        }
        let mut out = HashMap::new();
        while let Some(joined) = set.join_next().await {
            if let Some(key) = keys.next() {
                set.spawn(fetch(key));
            }
            // A panicked fetch task is the one case with no key to report
            // against -- everything else (including a real Err from the
            // fetch itself) is captured in the map, not dropped.
            if let Ok((key, result)) = joined {
                out.insert(key, result);
            }
        }
        out
    }

    /// [`Self::load_many`] for keys that came from a listing: one value per
    /// key, in their order, `None` for one deleted since. Anything else is an
    /// error, because the caller's own caller couldn't tell a short answer from
    /// a complete one.
    pub(crate) async fn load_listed<T>(
        &self,
        backend: &Arc<dyn Backend>,
        cipher: &Arc<Cipher>,
        keys: Vec<String>,
    ) -> Result<Vec<Option<T>>>
    where
        T: DeserializeOwned + Default + Send + 'static,
    {
        let mut loaded = self.load_many::<T>(backend, cipher, keys.iter().cloned()).await;
        let mut out = Vec::with_capacity(keys.len());
        for key in keys {
            // No result at all is a fetch task that panicked, not a missing key.
            let result = loaded.remove(&key).context("its fetch died");
            let value = match result.flatten() {
                // A cache may still remember as absent a key created since, so
                // only the store can say a listed one was deleted.
                Ok(None) => get_json_uncached::<T>(backend.as_ref(), &key, cipher)
                    .await
                    .map(|(value, etag)| etag.is_some().then_some(value)),
                other => other,
            };
            out.push(value.with_context(|| format!("couldn't load {key}"))?);
        }
        Ok(out)
    }
}
