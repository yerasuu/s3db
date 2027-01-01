//! A [`Backend`] decorator that memoizes `get` within one request/
//! operation's lifetime — deliberately *not* a process-wide cache.
//! several processes can run against the same bucket at once, so a cached
//! record that outlived the request it was built for could let stale data
//! (a revoked permission, say) stay "live" longer than it should. Callers are expected to build one `RequestCache` per connection
//! or request and drop it afterward — never stash it somewhere long-lived.

use crate::backend::{Backend, Cas, DeleteOutcome};
use anyhow::{Context, Result};
use std::collections::{HashMap, HashSet};
#[cfg(feature = "streaming")]
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

/// A cached `get` result: raw body plus its etag, exactly [`Backend::get`]'s
/// own return shape.
type CachedGet = (Vec<u8>, Option<String>);

/// Wraps an inner [`Backend`], remembering the result of each `get` so a
/// second read of the same key within the same `RequestCache`'s lifetime
/// doesn't hit the inner backend again. Any write-shaped call
/// (`put_cas`/`put_stream`/`delete`/`delete_many`) invalidates the keys it touches rather
/// than trying to patch the cached value in place — guessing the post-write
/// etag isn't worth the risk of getting it wrong, a forced re-fetch is cheap
/// and always correct.
///
/// A write that returns an error, doesn't confirm every delete, or whose future
/// is dropped before the inner backend answers may still be applied, at any
/// later moment (a commit on a blocking thread, a request already sent): the
/// keys it touched are read from the inner backend for the rest of this cache's
/// life.
#[derive(Debug)]
pub struct RequestCache {
    pub(crate) inner: Arc<dyn Backend>,
    reads: Mutex<Reads>,
    /// Bumped under the `reads` lock by [`Backend::evict`] and by every write,
    /// so that a read begun before either isn't remembered. Not per key: the
    /// map only lives for one request, so losing another key's read costs next
    /// to nothing.
    evictions: AtomicU64,
}

#[derive(Debug, Default)]
struct Reads {
    cached: HashMap<String, CachedGet>,
    /// Keys of unconfirmed writes, never memoized again: nothing tells when,
    /// or whether, such a write lands.
    unsettled: HashSet<String>,
}

/// A write on its way through the cache. Its keys are forgotten on drop, so
/// that a caller who stops waiting for it doesn't keep the old values.
struct PendingWrite<'a> {
    cache: &'a RequestCache,
    keys: Vec<&'a str>,
    confirmed: bool,
}

impl PendingWrite<'_> {
    /// `confirmed` is false when the answer leaves open that the write is
    /// still to be applied.
    fn finish(mut self, confirmed: bool) {
        self.confirmed = confirmed;
    }
}

impl Drop for PendingWrite<'_> {
    fn drop(&mut self) {
        let mut reads = self.cache.reads();
        self.cache.invalidate(&mut reads, &self.keys);
        if !self.confirmed {
            reads.unsettled.extend(self.keys.iter().map(|key| key.to_string()));
        }
    }
}

impl RequestCache {
    pub fn new(inner: Arc<dyn Backend>) -> Self {
        RequestCache {
            inner,
            reads: Mutex::default(),
            evictions: AtomicU64::new(0),
        }
    }

    /// A poisoned lock is still good: each entry is inserted or removed whole,
    /// and panicking again from [`PendingWrite::drop`] would abort.
    fn reads(&self) -> MutexGuard<'_, Reads> {
        self.reads.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Forgets `keys`, along with any read of them still in flight, which may
    /// be carrying the value from before the write that calls this.
    fn invalidate(&self, reads: &mut Reads, keys: &[&str]) {
        self.evictions.fetch_add(1, Ordering::Relaxed);
        for &key in keys {
            reads.cached.remove(key);
        }
    }

    fn pending_write<'a>(&'a self, keys: impl IntoIterator<Item = &'a str>) -> PendingWrite<'a> {
        PendingWrite {
            cache: self,
            keys: keys.into_iter().collect(),
            confirmed: false,
        }
    }
}

#[async_trait::async_trait]
impl crate::atomic::AtomicBackend for RequestCache {
    async fn commit_batch(&self, ops: Vec<crate::atomic::BatchOp>) -> Result<crate::atomic::BatchOutcome> {
        let touched: Vec<String> = ops.iter().map(|op| op.key().to_string()).collect();
        let inner = self
            .inner
            .as_atomic()
            .context("RequestCache::commit_batch: the wrapped backend has no native transaction")?;
        let write = self.pending_write(touched.iter().map(String::as_str));
        let result = inner.commit_batch(ops).await;
        write.finish(result.is_ok());
        result
    }
}

#[async_trait::async_trait]
impl Backend for RequestCache {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    /// Same reasoning as [`crate::CachedBackend`]: this layer claims the
    /// capability so its own invalidation still runs, rather than handing out
    /// a reference that would let a batch bypass it. See
    /// [`Backend::as_atomic`].
    fn as_atomic(&self) -> Option<&dyn crate::atomic::AtomicBackend> {
        self.inner
            .as_atomic()
            .map(|_| self as &dyn crate::atomic::AtomicBackend)
    }

    fn as_range(&self) -> Option<&dyn crate::range::RangeBackend> {
        self.inner.as_range()
    }

    fn as_spool(&self) -> Option<&crate::spool::SpooledBackend> {
        self.inner.as_spool()
    }

    fn max_list_bytes(&self) -> u64 {
        self.inner.max_list_bytes()
    }

    async fn hides_nested_keys(&self) -> Result<bool> {
        self.inner.hides_nested_keys().await
    }

    fn evict(&self, key: &str) {
        // Below first, or a `get` in between would memoize the old entry again.
        self.inner.evict(key);
        self.invalidate(&mut self.reads(), &[key]);
    }

    async fn get(&self, key: &str) -> Result<CachedGet> {
        if let Some(hit) = self.reads().cached.get(key) {
            return Ok(hit.clone());
        }
        let evictions = self.evictions.load(Ordering::Relaxed);
        let value = self.inner.get(key).await?;
        let mut reads = self.reads();
        if self.evictions.load(Ordering::Relaxed) == evictions && !reads.unsettled.contains(key) {
            reads.cached.insert(key.to_string(), value.clone());
        }
        drop(reads);
        Ok(value)
    }

    async fn get_uncached(&self, key: &str) -> Result<CachedGet> {
        let evictions = self.evictions.load(Ordering::Relaxed);
        let value = self.inner.get_uncached(key).await?;
        let mut reads = self.reads();
        if self.evictions.load(Ordering::Relaxed) == evictions && !reads.unsettled.contains(key) {
            reads.cached.insert(key.to_string(), value.clone());
        } else {
            // What is remembered may be older than this answer.
            reads.cached.remove(key);
        }
        drop(reads);
        Ok(value)
    }

    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        // Invalidate regardless of outcome: even a `Cas::Conflict` means the
        // stored value may have changed underneath us since our last read.
        let write = self.pending_write([key]);
        let result = self.inner.put_cas(key, body, expected_etag).await;
        write.finish(result.is_ok());
        result
    }

    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        let write = self.pending_write([key]);
        let result = self.inner.delete(key).await;
        write.finish(result.as_ref().is_ok_and(DeleteOutcome::all_confirmed));
        result
    }

    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        let write = self.pending_write(keys.iter().map(String::as_str));
        let result = self.inner.delete_many(keys).await;
        write.finish(result.as_ref().is_ok_and(DeleteOutcome::all_confirmed));
        result
    }

    async fn delete_cas(&self, key: &str, expected_etag: &str) -> Result<Cas> {
        if crate::backend::is_reaching_own_driver() {
            return self.inner.delete_cas(key, expected_etag).await;
        }
        let write = self.pending_write([key]);
        let result = self.inner.delete_cas(key, expected_etag).await;
        write.finish(result.is_ok());
        result
    }

    async fn list_page(&self, prefix: &str, after: Option<&str>, limit: usize) -> Result<crate::backend::ListPage> {
        self.inner.list_page(prefix, after, limit).await
    }

    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        self.inner.list_prefix(prefix).await
    }

    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.inner.get_range(key, offset, len).await
    }

    #[cfg(feature = "streaming")]
    async fn put_stream(&self, key: &str, source: &Path) -> Result<()> {
        let write = self.pending_write([key]);
        let result = self.inner.put_stream(key, source).await;
        write.finish(result.is_ok());
        result
    }

    #[cfg(feature = "streaming")]
    async fn get_stream(&self, key: &str, dest: &Path) -> Result<()> {
        self.inner.get_stream(key, dest).await
    }

    #[cfg(feature = "streaming")]
    async fn get_stream_to(&self, key: &str, dest: &mut (dyn tokio::io::AsyncWrite + Send + Unpin)) -> Result<()> {
        self.inner.get_stream_to(key, dest).await
    }
}
