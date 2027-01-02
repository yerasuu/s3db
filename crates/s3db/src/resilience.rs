//! Decorator stack between a `Collection`/`SecondaryIndex`/`txn::run` call
//! and the real driver, in one fixed composition order
//! ([`build_resilient_backend`]):
//!
//! ```text
//! MeteredBackend       (records what happened)
//!   -> SpooledBackend     (durable local queue, only for what is enqueued, see `crate::spool`)
//!     -> CachedBackend     (cross-request LRU of raw bytes, see `cache`)
//!       -> RetryBackend      (orchestrates retries, backoff between attempts)
//!         -> ThrottledBackend  (per-lane permit + circuit breaker, held only
//!                               during the actual network call)
//!           -> the real driver
//! ```
//!
//! [`crate::spool::SpooledBackend`] sits above the cache, so that what
//! [`crate::spool::SpooledBackend::recover_pending`] delivers gets
//! `CachedBackend`'s invalidate-on-write behavior, instead of leaving a
//! stale cached miss behind. It queues nothing by itself: a write through the stack
//! reaches the store or fails, and only [`crate::spool::SpooledBackend::enqueue`] leaves
//! one for later. It is there for any `inner` that isn't already a
//! [`crate::local::LocalBackend`], whose store is the same disk the queue
//! would be on. Until something is queued, or a request gets no answer, it writes
//! nothing to disk.
//!
//! Reads, writes and listings travel independent lanes through the throttle
//! (see `Lane`): each has its own concurrency budget *and* its own circuit
//! breaker, so one of them going bad can't fail-fast the others.
//!
//! Retry sits *outside* throttle deliberately: each individual attempt
//! (including retries) acquires and releases its own permit around just
//! that one call, so a retry's backoff sleep never holds a permit hostage
//! -- the opposite order would let a slow retry sequence starve the
//! concurrency budget everything else is competing for, which is exactly
//! the pressure that pushes the circuit breaker to open on load it
//! generated itself.
//!
//! The cache sits *outside* both of them, which is what makes a hit a hit:
//! a key this process already holds is served straight from memory/disk,
//! ahead of everything below. Underneath the throttle -- where this stack
//! used to put it -- a cache hit still had to queue for a concurrency
//! permit it was never going to use, waiting behind in-flight network calls
//! for data that needed no network at all; and worse, it went through the
//! circuit breaker, so once the breaker opened every cached read started
//! failing too, at exactly the moment a local copy was most worth having.
//! Above them, a hit costs nothing and stays available while the backend
//! is down; a miss still goes through retry and throttle to the driver,
//! unchanged.
//!
//! Metering stays outermost so what it counts is still every logical call
//! the caller made -- hits included -- rather than only the ones that
//! missed and reached the network.
//!
//! [`crate::request_cache::RequestCache`] is not part of this stack: it
//! belongs *outside* all of it, at the application layer, wrapping whatever
//! [`build_resilient_backend`] returns -- its own invalidation needs to see
//! the result of a write after retry/throttle have already run, not before.

use crate::backend::{
    Backend, Cas, DeleteOutcome, TransientDeletes, UnexplainedConflict, is_contended, is_refused, is_unsent, overtaken,
    replaced, retrying, unsent, watch_delete,
};
use crate::cache::{CacheConfig, CachedBackend};
use crate::conditional_deletes::NO_ETAG;
use crate::metrics::SharedMetrics;
use crate::permits::Permits;
use crate::pulse::Pulse;
use anyhow::Result;
use std::borrow::Cow;
use std::collections::HashSet;
use std::num::NonZeroU64;
#[cfg(feature = "streaming")]
use std::path::Path;
use std::path::PathBuf;
#[cfg(feature = "streaming")]
use std::pin::Pin;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::Waker;
#[cfg(feature = "streaming")]
use std::task::{Context, Poll};
use std::time::{Duration, Instant};
#[cfg(feature = "streaming")]
use tokio::io::AsyncWrite;

/// Sizing/policy for the whole stack. Connection-pool sizing for the
/// underlying HTTP client (`s3`'s own driver construction)
/// isn't a field here -- it's configured once, at driver-construction time,
/// not per-call -- but it should be sized to match (not exceed)
/// `max_concurrent_get + max_concurrent_put + max_concurrent_list`, with
/// keep-alive on and a generous idle timeout: otherwise the concurrency this
/// config grants can end up bottlenecked on re-establishing connections
/// `ThrottledBackend` already decided could be in flight.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
/// Every field is optional in a config file: whatever a caller omits comes from
/// [`Default`], so a config only ever spells out what it actually changes.
#[serde(default, deny_unknown_fields)]
#[non_exhaustive]
pub struct ResilienceConfig {
    /// Local directory this stack's on-disk state lives under — today just
    /// `local_dir/spool` for the queue of [`crate::spool::SpooledBackend`], with any
    /// non-local `inner` (see [`build_resilient_backend`]). Defaults to `./local`.
    ///
    /// Several processes may share it (each queues in its own file), and so
    /// may different `s3`/`r2` backends. A driver from outside this crate needs
    /// one to itself, since recovery delivers orphaned files to its own
    /// `inner` — see [`crate::spool`].
    pub local_dir: PathBuf,
    /// How much the queue in `local_dir/spool` may hold, 256 MiB by default; zero is an error
    /// in a config file. Processes that share `local_dir` should all have the same value: see
    /// [`crate::spool::SpooledBackend::with_max_queued_bytes`].
    pub max_queued_bytes: NonZeroU64,
    /// This and the next two are each lane's limit; zero is taken as one.
    pub max_concurrent_get: usize,
    pub max_concurrent_put: usize,
    pub max_concurrent_list: usize,
    pub max_retries: u32,
    /// `base_backoff_ms` in a config file — see `crate::serde_duration`.
    #[serde(rename = "base_backoff_ms", with = "crate::serde_duration")]
    pub base_backoff: Duration,
    pub circuit_breaker: CircuitBreakerConfig,
    pub cache: CacheConfig,
}

impl ResilienceConfig {
    /// Sets [`Self::local_dir`].
    #[must_use]
    pub fn with_local_dir(mut self, local_dir: PathBuf) -> Self {
        self.local_dir = local_dir;
        self
    }

    /// Sets [`Self::max_queued_bytes`].
    #[must_use]
    pub fn with_max_queued_bytes(mut self, max_queued_bytes: NonZeroU64) -> Self {
        self.max_queued_bytes = max_queued_bytes;
        self
    }

    /// Sets [`Self::max_concurrent_get`].
    #[must_use]
    pub fn with_max_concurrent_get(mut self, max_concurrent_get: usize) -> Self {
        self.max_concurrent_get = max_concurrent_get;
        self
    }

    /// Sets [`Self::max_concurrent_put`].
    #[must_use]
    pub fn with_max_concurrent_put(mut self, max_concurrent_put: usize) -> Self {
        self.max_concurrent_put = max_concurrent_put;
        self
    }

    /// Sets [`Self::max_concurrent_list`].
    #[must_use]
    pub fn with_max_concurrent_list(mut self, max_concurrent_list: usize) -> Self {
        self.max_concurrent_list = max_concurrent_list;
        self
    }

    /// Sets [`Self::max_retries`].
    #[must_use]
    pub fn with_max_retries(mut self, max_retries: u32) -> Self {
        self.max_retries = max_retries;
        self
    }

    /// Sets [`Self::base_backoff`].
    #[must_use]
    pub fn with_base_backoff(mut self, base_backoff: Duration) -> Self {
        self.base_backoff = base_backoff;
        self
    }

    /// Sets [`Self::circuit_breaker`].
    #[must_use]
    pub fn with_circuit_breaker(mut self, circuit_breaker: CircuitBreakerConfig) -> Self {
        self.circuit_breaker = circuit_breaker;
        self
    }

    /// Sets [`Self::cache`].
    #[must_use]
    pub fn with_cache(mut self, cache: CacheConfig) -> Self {
        self.cache = cache;
        self
    }
}

impl Default for ResilienceConfig {
    fn default() -> Self {
        ResilienceConfig {
            local_dir: PathBuf::from("./local"),
            max_queued_bytes: crate::spool::DEFAULT_MAX_QUEUED_BYTES,
            max_concurrent_get: 64,
            max_concurrent_put: 32,
            max_concurrent_list: 16,
            max_retries: 4,
            base_backoff: Duration::from_millis(100),
            circuit_breaker: CircuitBreakerConfig::default(),
            cache: CacheConfig::default(),
        }
    }
}

/// What [`build_resilient_backend`] hands back. [`Self::backend`] is what
/// every caller (`Collection`, `SecondaryIndex`, `txn::run`, ...) uses.
/// [`Self::spool`] is `Some` exactly when the stack actually wrapped `inner`
/// in a [`crate::spool::SpooledBackend`] (a non-local driver — see
/// [`build_resilient_backend`]'s own doc) — the concrete handle
/// [`crate::spool::SpooledBackend::enqueue`] and
/// [`crate::spool::SpooledBackend::recover_pending`] need, which is
/// otherwise unreachable once erased into `Arc<dyn Backend>`.
#[non_exhaustive]
pub struct ResilientBackend {
    pub backend: Arc<dyn Backend>,
    pub spool: Option<Arc<crate::spool::SpooledBackend>>,
}

/// Builds the fixed composition order this module's doc comment describes.
///
/// [`crate::spool::SpooledBackend`] wraps every `inner` except one that's
/// already a [`crate::local::LocalBackend`] — see this module's doc comment
/// for why a local driver has no use for the queue.
pub fn build_resilient_backend(
    inner: Arc<dyn Backend>,
    config: ResilienceConfig,
    metrics: SharedMetrics,
) -> ResilientBackend {
    let is_local = inner.as_any().downcast_ref::<crate::local::LocalBackend>().is_some();
    // Asked here, while the driver is still in hand.
    let spool_owner = crate::spool::owner_of(inner.as_ref());
    let throttled: Arc<dyn Backend> = Arc::new(ThrottledBackend::new(inner, &config));
    let retried: Arc<dyn Backend> = Arc::new(RetryBackend::new(throttled, config.max_retries, config.base_backoff));
    let cached: Arc<dyn Backend> = Arc::new(CachedBackend::new(retried, config.cache.clone()));
    let (spooled, spool): (Arc<dyn Backend>, Option<Arc<crate::spool::SpooledBackend>>) = if is_local {
        (cached, None)
    } else {
        let spool = crate::spool::SpooledBackend::with_owner(cached, config.local_dir.join("spool"), spool_owner);
        let spool = Arc::new(spool.with_max_queued_bytes(config.max_queued_bytes));
        (Arc::clone(&spool) as Arc<dyn Backend>, Some(spool))
    };
    ResilientBackend {
        backend: Arc::new(MeteredBackend::new(spooled, metrics)),
        spool,
    }
}

/// Passes a download on to its consumer's writer, noting whether that writer
/// is what failed it.
#[cfg(feature = "streaming")]
struct WatchedWriter<'a> {
    dest: &'a mut (dyn AsyncWrite + Send + Unpin),
    failed: bool,
}

#[cfg(feature = "streaming")]
impl<'a> WatchedWriter<'a> {
    fn new(dest: &'a mut (dyn AsyncWrite + Send + Unpin)) -> Self {
        WatchedWriter { dest, failed: false }
    }

    fn note<T>(&mut self, poll: Poll<std::io::Result<T>>) -> Poll<std::io::Result<T>> {
        self.failed |= matches!(poll, Poll::Ready(Err(_)));
        poll
    }
}

#[cfg(feature = "streaming")]
impl AsyncWrite for WatchedWriter<'_> {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<std::io::Result<usize>> {
        let poll = Pin::new(&mut *self.dest).poll_write(cx, buf);
        // A writer that takes nothing more fails the copy just the same.
        self.failed |= !buf.is_empty() && matches!(poll, Poll::Ready(Ok(0)));
        self.note(poll)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        let poll = Pin::new(&mut *self.dest).poll_flush(cx);
        self.note(poll)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        let poll = Pin::new(&mut *self.dest).poll_shutdown(cx);
        self.note(poll)
    }
}

/// Whether another attempt is of no use: it would fail the same way, as the store refuses the request,
/// or it has the object and can't give it, as the `files` engine with a damaged
/// version counter. The latter says nothing about the other objects, so it must
/// not open the breaker for them either. Or it would do harm, as the driver can't tell whether this
/// one was carried out, and says that it isn't to be sent again.
fn is_final(err: &anyhow::Error) -> bool {
    crate::backend::is_permanent(err) || crate::error::is_corrupt(err) || crate::backend::is_undecided(err)
}

/// [`crate::ErrorKind::Unconfirmed`] for `err`, the last thing known of a write or delete
/// that an earlier attempt may have carried out. Only its text is kept: still marked as
/// permanent it would read as "nothing was done", which holds for the last attempt alone.
pub(crate) fn in_doubt(what: &str, err: &anyhow::Error) -> anyhow::Error {
    crate::error::ErrorKind::Unconfirmed.tag(anyhow::anyhow!("couldn't tell whether {what} landed: {err:#}"))
}

/// Records a counter per call (`s3db_backend_<op>_total`) and per outcome
/// (`s3db_backend_<op>_errors_total` on `Err`, or on a delete left
/// unconfirmed) -- the outermost layer, so
/// what it counts already reflects every retry/throttle decision below it,
/// not raw per-attempt noise.
pub struct MeteredBackend {
    pub(crate) inner: Arc<dyn Backend>,
    metrics: SharedMetrics,
}

impl std::fmt::Debug for MeteredBackend {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MeteredBackend").field("inner", &self.inner).finish()
    }
}

impl MeteredBackend {
    pub fn new(inner: Arc<dyn Backend>, metrics: SharedMetrics) -> Self {
        MeteredBackend { inner, metrics }
    }

    fn record<T>(&self, op: &str, result: &Result<T>) {
        self.count(op, result.is_err());
    }

    fn record_delete(&self, op: &str, result: &Result<DeleteOutcome>) {
        self.count(op, !result.as_ref().is_ok_and(DeleteOutcome::all_confirmed));
    }

    fn count(&self, op: &str, failed: bool) {
        self.metrics.counter(&format!("s3db_backend_{op}_total"), 1);
        if failed {
            self.metrics.counter(&format!("s3db_backend_{op}_errors_total"), 1);
        }
    }
}

#[async_trait::async_trait]
impl Backend for MeteredBackend {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    /// Forwards the capability: this layer only observes traffic, so a call
    /// that goes straight to the inner backend loses its metrics and nothing
    /// else -- see [`Backend::as_atomic`] for the layers where that
    /// trade-off would not be acceptable.
    fn as_atomic(&self) -> Option<&dyn crate::atomic::AtomicBackend> {
        self.inner.as_atomic()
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
        self.inner.evict(key);
    }

    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        let result = self.inner.get(key).await;
        self.record("get", &result);
        result
    }

    async fn get_uncached(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        let result = self.inner.get_uncached(key).await;
        self.record("get", &result);
        result
    }

    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        let result = self.inner.put_cas(key, body, expected_etag).await;
        self.record("put", &result);
        result
    }

    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        let result = self.inner.delete(key).await;
        self.record_delete("delete", &result);
        result
    }

    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        let result = self.inner.delete_many(keys).await;
        self.record_delete("delete_many", &result);
        result
    }

    async fn delete_cas(&self, key: &str, expected_etag: &str) -> Result<Cas> {
        let result = self.inner.delete_cas(key, expected_etag).await;
        self.record("delete_cas", &result);
        result
    }

    async fn list_page(&self, prefix: &str, after: Option<&str>, limit: usize) -> Result<crate::backend::ListPage> {
        let result = self.inner.list_page(prefix, after, limit).await;
        self.record("list", &result);
        result
    }
    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        let result = self.inner.list_prefix(prefix).await;
        self.record("list", &result);
        result
    }

    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        let result = self.inner.get_range(key, offset, len).await;
        self.record("get_range", &result);
        result
    }

    #[cfg(feature = "streaming")]
    async fn put_stream(&self, key: &str, source: &Path) -> Result<()> {
        let result = self.inner.put_stream(key, source).await;
        self.record("put_stream", &result);
        result
    }

    #[cfg(feature = "streaming")]
    async fn get_stream(&self, key: &str, dest: &Path) -> Result<()> {
        let result = self.inner.get_stream(key, dest).await;
        self.record("get_stream", &result);
        result
    }

    #[cfg(feature = "streaming")]
    async fn get_stream_to(&self, key: &str, dest: &mut (dyn AsyncWrite + Send + Unpin)) -> Result<()> {
        let mut dest = WatchedWriter::new(dest);
        let result = self.inner.get_stream_to(key, &mut dest).await;
        // Under `get_stream`'s name, which is what these downloads were counted
        // as while they went through a file. As then, a writer that failed is
        // not an error of the backend.
        self.record("get_stream", if dest.failed { &Ok(()) } else { &result });
        result
    }
}

/// Full jitter: a random delay in `[0, base * 2^attempt]` -- spreads out a
/// herd of callers that all started retrying at the same moment instead of
/// them all retrying in lockstep. Shared by [`RetryBackend`] (retrying a
/// transient transport failure) and
/// [`crate::collection::Collection::update`] (retrying a lost CAS race):
/// different causes, but the same thundering-herd problem and the same
/// answer to it, so one implementation rather than two that drift.
pub(crate) fn full_jitter_backoff(base: Duration, attempt: u32) -> Duration {
    let max = base.saturating_mul(1u32 << attempt.min(10));
    let mut jitter = [0u8; 8];
    match getrandom::fill(&mut jitter) {
        // RNG unavailable: fall back to the unjittered max delay rather than
        // panicking mid-retry-loop over a missing jitter source.
        Err(_) => max,
        Ok(()) => {
            let fraction = u64::from_le_bytes(jitter) as f64 / u64::MAX as f64;
            max.mul_f64(fraction)
        }
    }
}

/// Retries a real `Err` (never a `Cas::Conflict`, which is a legitimate
/// business outcome, not a failure) up to `max_retries` times, exponential
/// backoff with jitter between attempts. Sits *outside*
/// [`ThrottledBackend`] -- see this module's doc comment for why the sleep
/// between attempts must never hold a concurrency permit.
///
/// A write or a delete can take effect in an attempt whose reply is lost, and a later
/// attempt then be turned down for good. That refusal isn't returned as such: for
/// `put_cas` the key is read back, which gives [`Cas::Ok`] if it holds what was written,
/// and otherwise the error is [`crate::ErrorKind::Unconfirmed`], as it is for the deletes.
/// So an error of `put_cas` or `delete_cas` that [`crate::backend::is_permanent`] accepts
/// means that nothing was done.
///
/// **A creation that is repeated can bring back what somebody else deleted**: if the first attempt
/// landed and the key was deleted before the next one, that one finds it free. An entry that
/// [`crate::Collection::put`] creates isn't sent again if its history shows that it had landed.
///
/// A `delete_cas` is also `Unconfirmed` if a later attempt meets a conflict and the key is
/// gone. The earlier one may have deleted it, or somebody else: unlike a write, a delete
/// leaves nothing to know it by. The version it names isn't there any more, whoever it was.
pub struct RetryBackend {
    pub(crate) inner: Arc<dyn Backend>,
    max_retries: u32,
    base_backoff: Duration,
}

impl std::fmt::Debug for RetryBackend {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RetryBackend")
            .field("inner", &self.inner)
            .field("max_retries", &self.max_retries)
            .finish()
    }
}

impl RetryBackend {
    pub fn new(inner: Arc<dyn Backend>, max_retries: u32, base_backoff: Duration) -> Self {
        RetryBackend {
            inner,
            max_retries,
            base_backoff,
        }
    }

    fn backoff_for(&self, attempt: u32) -> Duration {
        full_jitter_backoff(self.base_backoff, attempt)
    }

    async fn run<T, F, Fut>(&self, f: F) -> Result<T>
    where
        F: Fn() -> Fut,
        Fut: std::future::Future<Output = Result<T>>,
    {
        let mut attempt = 0;
        loop {
            match self.attempt(f()).await {
                Ok(value) => return Ok(value),
                // A driver already checked this error's status code and
                // knows no amount of retrying will fix it (bad request,
                // auth failure, not found, ...) -- fail fast instead of
                // burning `max_retries` round trips against a request
                // that's never going to succeed.
                Err(err) if is_final(&err) => return Err(err),
                Err(err) if attempt >= self.max_retries => return Err(err),
                Err(_) => {
                    tokio::time::sleep(self.backoff_for(attempt)).await;
                    attempt += 1;
                }
            }
        }
    }

    /// Runs one attempt of a read, a listing or a delete, telling the driver
    /// not to retry it as well when this layer is going to.
    async fn attempt<F: Future>(&self, call: F) -> F::Output {
        if self.max_retries == 0 {
            call.await
        } else {
            retrying(call).await
        }
    }

    /// [`Self::run`] for a delete, which reports most failures in its
    /// outcome rather than as an `Err`. Those are retried only when the driver
    /// says another attempt may work.
    ///
    /// A final `Err` is [`in_doubt`] if an earlier attempt may have reached the store: one that the circuit breaker
    /// didn't let through did not.
    async fn run_delete<F, Fut>(&self, f: F) -> Result<DeleteOutcome>
    where
        F: Fn() -> Fut,
        Fut: std::future::Future<Output = Result<DeleteOutcome>>,
    {
        let mut attempt = 0;
        let mut may_have_landed = false;
        loop {
            let (result, transient) = watch_delete(self.attempt(f())).await;
            let retry = match &result {
                Ok(outcome) => !transient.keys.is_empty() && !outcome.all_confirmed(),
                Err(err) => !is_final(err),
            };
            if !retry && may_have_landed {
                return result.map_err(|err| in_doubt("a repeated delete", &err));
            }
            if !retry || attempt >= self.max_retries {
                return result;
            }
            may_have_landed |= !result.as_ref().is_err_and(is_unsent);
            tokio::time::sleep(self.backoff_for(attempt)).await;
            attempt += 1;
        }
    }

    /// [`Self::run_delete`] for a batch. Only the keys reported as worth
    /// another attempt are sent again: one already deleted may have been
    /// written anew in the meantime. A report naming a key that wasn't sent (a
    /// wrapper below renames keys) leaves no way to tell, so the whole batch
    /// goes again.
    async fn run_delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        let mut pending = Cow::Borrowed(keys);
        let mut confirmed = 0;
        let mut attempt = 0;
        // As in `run_delete`.
        let mut may_have_landed = false;
        loop {
            let (result, TransientDeletes { keys: transient, .. }) =
                watch_delete(self.attempt(self.inner.delete_many(&pending))).await;
            match result {
                Ok(outcome) => {
                    may_have_landed = true;
                    if transient.is_empty() || outcome.all_confirmed() || attempt >= self.max_retries {
                        return Ok(DeleteOutcome {
                            attempted: outcome.attempted + (keys.len() - pending.len()),
                            confirmed: outcome.confirmed + confirmed,
                        });
                    }
                    let sent: HashSet<&str> = pending.iter().map(String::as_str).collect();
                    if transient.iter().all(|key| sent.contains(key.as_str())) {
                        confirmed += outcome.confirmed;
                        pending = Cow::Owned(transient);
                    }
                }
                Err(err) if is_final(&err) && may_have_landed => {
                    return Err(in_doubt(&format!("a repeated delete of {} keys", keys.len()), &err));
                }
                Err(err) if is_final(&err) || attempt >= self.max_retries => return Err(err),
                Err(err) => may_have_landed |= !is_unsent(&err),
            }
            tokio::time::sleep(self.backoff_for(attempt)).await;
            attempt += 1;
        }
    }

    /// Same retry loop as [`Self::run`], but aware that a `Conflict` seen
    /// only *after* we've already retried a transport failure might be our
    /// own previous attempt landing server-side, not a real competing
    /// writer -- the client saw `Err` (e.g. a dropped connection after the
    /// write actually committed), retried the same conditional write, and
    /// that retry now fails its own precondition against the object it
    /// just wrote. Re-reading and comparing the stored body before
    /// reporting `Conflict` tells the two cases apart.
    ///
    /// Another body there doesn't prove that this one was never stored: it may have been
    /// replaced since. The answer is still `Conflict`, and [`crate::doubt`] is told.
    ///
    /// When that read fails too, its error is the answer: on a `Conflict` a
    /// read-modify-write loop derives its change again, on top of the write
    /// that may have landed.
    ///
    /// An error that ends the retries, such as a credential revoked between two
    /// attempts, tells as little about the earlier ones. The key is read then as
    /// well, and if it doesn't hold this write the answer is
    /// [`crate::ErrorKind::Unconfirmed`], even with the key as it was before: a
    /// request without an answer may still be on its way. Except when the store can
    /// never hold the key or the value, which goes for every attempt.
    ///
    /// An attempt that the circuit breaker didn't let through can't have landed, so it doesn't
    /// count as an earlier one.
    ///
    /// The key of a creation that landed may be free again, by the delete of somebody else, and sending it once more
    /// would undo that. An entry of a collection leaves a copy in its history, which is looked for first; if it can't be
    /// read the answer is [`crate::ErrorKind::Unconfirmed`]. Nothing tells for any other key, nor if the earlier attempt
    /// lands and is deleted after that look.
    async fn run_put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        let entry = match expected_etag {
            Some(_) => None,
            None => crate::doubt::entry_being_created(),
        };
        let mut attempt = 0;
        let mut may_have_landed = false;
        loop {
            if may_have_landed && let Some((collection, name)) = &entry {
                let look =
                    || crate::doubt::was_created_and_replaced(self.inner.as_ref(), (collection, name, key), &body);
                match self.run(look).await {
                    Ok(true) => return Ok(Cas::Ok),
                    Ok(false) => {}
                    Err(err) => {
                        let err = err.context("its history can't be read");
                        return Err(in_doubt(&format!("the write to {key}"), &err));
                    }
                }
            }
            match self.inner.put_cas(key, body.clone(), expected_etag).await {
                Ok(Cas::Conflict) if may_have_landed => {
                    // The confirming read matters more here than an
                    // ordinary request: a transient failure on it must not
                    // be mistaken for "no, this wasn't my own write" -- it
                    // means this can't tell either way yet, not that it
                    // already knows the answer is `Conflict`. So it gets
                    // the same retry treatment as the write itself, not a
                    // single, unretried attempt that a read-after-write
                    // hiccup could turn into a false `Conflict` for a write
                    // that actually landed.
                    return match self.confirm_own_write(key, &body).await {
                        Ok(true) => Ok(Cas::Ok),
                        Ok(false) => {
                            // It may have landed all the same, and been replaced since.
                            crate::doubt::notice_doubt(body);
                            Ok(Cas::Conflict)
                        }
                        // Only the text, as in `in_doubt`: it was the read that failed.
                        Err(err) => {
                            Err(anyhow::anyhow!("{err:#}").context(UnexplainedConflict { key: key.to_string() }))
                        }
                    };
                }
                Ok(value) => return Ok(value),
                Err(err) if may_have_landed && is_final(&err) && !is_refused(&err) => {
                    let what = format!("the write to {key}");
                    return match self.confirm_own_write(key, &body).await {
                        Ok(true) => Ok(Cas::Ok),
                        Ok(false) => Err(in_doubt(&what, &err)),
                        Err(unread) => Err(in_doubt(
                            &what,
                            &err.context(format!("reading it back failed ({unread:#})")),
                        )),
                    };
                }
                Err(err) if is_final(&err) => return Err(err),
                // It is of the last attempt alone, like a refusal.
                Err(err) if attempt >= self.max_retries && may_have_landed && is_unsent(&err) => {
                    return Err(in_doubt(&format!("the write to {key}"), &err));
                }
                Err(err) if attempt >= self.max_retries => return Err(err),
                Err(err) => {
                    may_have_landed |= !is_unsent(&err);
                    tokio::time::sleep(self.backoff_for(attempt)).await;
                    attempt += 1;
                }
            }
        }
    }

    /// [`Self::run_put_cas`]'s reasoning applied to a delete: after a
    /// transport failure was retried, a `Conflict` may be the first attempt
    /// having removed the key already. But that the key is gone doesn't prove it: another
    /// process may have deleted it, or replaced that version and deleted its own. `Ok` would tell both
    /// that it was them, and a count, a claim or a cursor can only go to one. So the answer is
    /// [`overtaken`], by which whoever only needs that version gone knows that it is, see
    /// [`crate::doubt::or_look_again`].
    ///
    /// Another version at the key doesn't prove that nothing was deleted either: somebody may have created it after the
    /// first attempt landed. A `Conflict` would say so, and the caller go on to delete that one too. It is [`replaced`].
    /// With the same version there it is only in doubt: equal bytes may have been stored again.
    ///
    /// When the confirming read fails too, that is the answer: the key may or
    /// may not be gone. Its error is flattened into the message so that a
    /// permanent one isn't taken for this delete's: callers read that as "no
    /// conditional delete here" and fall back to an unconditional one. A
    /// permanent error of an attempt after the first is treated the same way.
    ///
    /// As in [`Self::run_put_cas`], an attempt that the circuit breaker didn't let through doesn't count as an earlier
    /// one: a key that is gone wasn't deleted by it.
    ///
    /// Nor is anything read back for [`NO_ETAG`], with which a caller only asks whether there are conditional deletes.
    /// No attempt can have deleted anything, and that the key isn't there would put a refusal in doubt.
    async fn run_delete_cas(&self, key: &str, expected_etag: &str) -> Result<Cas> {
        if expected_etag == NO_ETAG {
            return self.run(|| self.inner.delete_cas(key, expected_etag)).await;
        }
        let mut attempt = 0;
        let mut may_have_landed = false;
        loop {
            match self.inner.delete_cas(key, expected_etag).await {
                Ok(Cas::Conflict) if may_have_landed => {
                    return Err(self.settle_delete(key, expected_etag, None).await);
                }
                Ok(value) => return Ok(value),
                Err(err) if may_have_landed && is_final(&err) && !is_refused(&err) => {
                    return Err(self.settle_delete(key, expected_etag, Some(err)).await);
                }
                Err(err) if is_final(&err) => return Err(err),
                // It is of the last attempt alone, like a refusal.
                Err(err) if attempt >= self.max_retries && may_have_landed && is_unsent(&err) => {
                    return Err(in_doubt(&format!("the delete of {key}"), &err));
                }
                Err(err) if attempt >= self.max_retries => return Err(err),
                Err(err) => {
                    may_have_landed |= !is_unsent(&err);
                    tokio::time::sleep(self.backoff_for(attempt)).await;
                    attempt += 1;
                }
            }
        }
    }

    /// The error of a delete of `expected_etag` that may have landed at an earlier attempt, by what is at `key` now.
    /// `err` is what ended it, or `None` for a conflict.
    ///
    /// The read is retried like [`Self::confirm_own_write`]. What a spool under this layer has queued for the key
    /// stays: it may have been queued after somebody else deleted the key. If this delete did, the spool knows, as it
    /// notes one before it is sent, and sets aside by itself a creation that was queued before.
    async fn settle_delete(&self, key: &str, expected_etag: &str, err: Option<anyhow::Error>) -> anyhow::Error {
        let what = format!("the delete of {key}");
        let (_, etag) = match self.run(|| self.inner.get(key)).await {
            Ok(read) => read,
            Err(unread) => {
                let err = match err {
                    Some(err) => err.context(format!("reading it back failed ({unread:#})")),
                    None => unread,
                };
                return in_doubt(&what, &err);
            }
        };
        let or_why = |why: &str| err.unwrap_or_else(|| anyhow::anyhow!("{why}"));
        match etag {
            None => overtaken(&what, &or_why("it is gone, and somebody else may have deleted it")),
            Some(etag) if etag != expected_etag => replaced(
                &what,
                &or_why("there is another version, which may have been created after it"),
            ),
            Some(_) => in_doubt(&what, &or_why("the store refused it, and that version is there")),
        }
    }

    /// Re-reads `key` up to `max_retries` times (same backoff as
    /// everywhere else here), reporting whether its body matches `body` --
    /// [`Self::run_put_cas`]'s way of telling "this was my own retried
    /// write landing" from "a real competing writer" apart. A confirming
    /// read that keeps failing is genuinely unknown, not evidence either
    /// way, so it comes back as `Err` rather than being coerced into a
    /// guess -- the caller decides what unknown should mean.
    async fn confirm_own_write(&self, key: &str, body: &[u8]) -> Result<bool> {
        let mut attempt = 0;
        loop {
            match self.attempt(self.inner.get(key)).await {
                // An absent key reads as an empty body, which may be what was written.
                Ok((current_body, etag)) => return Ok(etag.is_some() && current_body == *body),
                Err(err) if is_final(&err) => return Err(err),
                Err(err) if attempt >= self.max_retries => return Err(err),
                Err(_) => {
                    tokio::time::sleep(self.backoff_for(attempt)).await;
                    attempt += 1;
                }
            }
        }
    }
}

#[async_trait::async_trait]
impl Backend for RetryBackend {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    /// Forwards the capability: this layer only observes traffic, so a call
    /// that goes straight to the inner backend loses its retries and nothing
    /// else -- see [`Backend::as_atomic`] for the layers where that
    /// trade-off would not be acceptable.
    fn as_atomic(&self) -> Option<&dyn crate::atomic::AtomicBackend> {
        self.inner.as_atomic()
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
        self.run(|| self.inner.hides_nested_keys()).await
    }

    fn evict(&self, key: &str) {
        self.inner.evict(key);
    }

    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.run(|| self.inner.get(key)).await
    }

    async fn get_uncached(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.run(|| self.inner.get_uncached(key)).await
    }

    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        self.run_put_cas(key, body, expected_etag).await
    }

    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        self.run_delete(|| self.inner.delete(key)).await
    }

    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        self.run_delete_many(keys).await
    }

    async fn delete_cas(&self, key: &str, expected_etag: &str) -> Result<Cas> {
        self.run_delete_cas(key, expected_etag).await
    }

    async fn list_page(&self, prefix: &str, after: Option<&str>, limit: usize) -> Result<crate::backend::ListPage> {
        self.run(|| self.inner.list_page(prefix, after, limit)).await
    }
    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        self.run(|| self.inner.list_prefix(prefix)).await
    }

    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.run(|| self.inner.get_range(key, offset, len)).await
    }

    #[cfg(feature = "streaming")]
    async fn put_stream(&self, key: &str, source: &Path) -> Result<()> {
        // Not retried: a stream reads `source` to completion once, retrying
        // would need to re-open/re-seek it, and streaming callers don't
        // need CAS semantics here in the first place (see `Backend::put_stream`'s
        // own doc comment) -- one attempt straight through.
        self.inner.put_stream(key, source).await
    }

    #[cfg(feature = "streaming")]
    async fn get_stream(&self, key: &str, dest: &Path) -> Result<()> {
        self.inner.get_stream(key, dest).await
    }

    #[cfg(feature = "streaming")]
    async fn get_stream_to(&self, key: &str, dest: &mut (dyn AsyncWrite + Send + Unpin)) -> Result<()> {
        // One attempt, like `get_stream`: what `dest` already received can't
        // be taken back.
        self.inner.get_stream_to(key, dest).await
    }
}

#[derive(Debug, Clone, Copy, serde::Serialize, serde::Deserialize)]
#[serde(default, deny_unknown_fields)]
#[non_exhaustive]
pub struct CircuitBreakerConfig {
    /// Consecutive real failures before the breaker opens: never a
    /// `Cas::Conflict`, nor a request the driver knows can't succeed however
    /// often it is retried (bad request, denied access, ...). Nor, with
    /// [`experimental_arbitration`](crate::S3Params::experimental_arbitration),
    /// a call that other writers of the key kept from going on.
    pub failure_threshold: u32,
    /// How long the breaker stays open (failing fast, not even calling the
    /// inner backend) before letting one trial call through. `open_duration_ms`
    /// in a config file.
    #[serde(rename = "open_duration_ms", with = "crate::serde_duration")]
    pub open_duration: Duration,
}

impl CircuitBreakerConfig {
    /// Sets [`Self::failure_threshold`].
    #[must_use]
    pub fn with_failure_threshold(mut self, failure_threshold: u32) -> Self {
        self.failure_threshold = failure_threshold;
        self
    }

    /// Sets [`Self::open_duration`].
    #[must_use]
    pub fn with_open_duration(mut self, open_duration: Duration) -> Self {
        self.open_duration = open_duration;
        self
    }
}

impl Default for CircuitBreakerConfig {
    fn default() -> Self {
        CircuitBreakerConfig {
            failure_threshold: 5,
            open_duration: Duration::from_secs(10),
        }
    }
}

#[derive(Debug)]
enum CircuitState {
    Closed,
    /// Since then.
    Open(Instant),
    /// One trial call is allowed through; its outcome decides `Closed` vs
    /// re-`Open`.
    HalfOpen(Arc<Pulse>),
}

struct CircuitBreaker {
    config: CircuitBreakerConfig,
    consecutive_failures: AtomicU32,
    state: Mutex<CircuitState>,
}

impl CircuitBreaker {
    fn new(config: CircuitBreakerConfig) -> Self {
        CircuitBreaker {
            config,
            consecutive_failures: AtomicU32::new(0),
            state: Mutex::new(CircuitState::Closed),
        }
    }

    /// `Some` if a call should even be attempted right now. The caller must
    /// hold the returned [`Admission`] until the call, which `pulse` follows,
    /// has an outcome.
    fn admit(&self, pulse: &Arc<Pulse>) -> Option<Admission<'_>> {
        let mut wakers = Vec::new();
        let mut state = self.lock_state();
        let is_trial = match &*state {
            CircuitState::Closed => false,
            CircuitState::Open(since) if since.elapsed() >= self.config.open_duration => true,
            // A trial is already in flight, unless nobody goes on with it: with no
            // outcome to come, the breaker would stay like this for good.
            CircuitState::HalfOpen(trial) if trial.has_stopped(&mut wakers) => true,
            CircuitState::Open(_) | CircuitState::HalfOpen(_) => {
                drop(state);
                wakers.into_iter().for_each(Waker::wake);
                return None;
            }
        };
        if is_trial {
            *state = CircuitState::HalfOpen(Arc::clone(pulse));
        }
        Some(Admission {
            breaker: self,
            unsettled_trial: is_trial.then(|| Arc::clone(pulse)),
        })
    }

    /// Admission only while nothing is wrong, never as the trial: for a call
    /// that may last as long as its consumer likes, during which a trial would
    /// keep every other call out.
    #[cfg(feature = "streaming")]
    fn admit_closed(&self) -> Option<Admission<'_>> {
        matches!(*self.lock_state(), CircuitState::Closed).then_some(Admission {
            breaker: self,
            unsettled_trial: None,
        })
    }

    /// The trial was dropped with no outcome: open again for a fresh
    /// `open_duration`, since a caller giving up is usually what a hung
    /// backend looks like. Only if it still is the trial: a call admitted before
    /// the breaker opened may have settled the state in the meantime, or another
    /// one taken its place.
    fn abandon_trial(&self, trial: &Arc<Pulse>) {
        let mut state = self.lock_state();
        if matches!(&*state, CircuitState::HalfOpen(current) if Arc::ptr_eq(current, trial)) {
            *state = CircuitState::Open(Instant::now());
        }
    }

    fn record_success(&self) {
        self.consecutive_failures.store(0, Ordering::SeqCst);
        *self.lock_state() = CircuitState::Closed;
    }

    fn record_failure(&self) {
        let failures = self.consecutive_failures.fetch_add(1, Ordering::SeqCst) + 1;
        let mut state = self.lock_state();
        if matches!(*state, CircuitState::HalfOpen(_)) || failures >= self.config.failure_threshold {
            *state = CircuitState::Open(Instant::now());
        }
    }

    /// The request itself was unacceptable (malformed, unauthorised, ...), or
    /// others were in its way while the store did answer. One
    /// caller repeating such a request must not cut the lane off for the rest,
    /// so it isn't a failure; nor is it a success, so the failures before it
    /// keep counting. A trial still has to end one way or the other, and it
    /// ends in `Closed` because the backend was there to refuse: with the
    /// count left where it was, the next real failure opens it again.
    fn record_rejection(&self) {
        let mut state = self.lock_state();
        if matches!(*state, CircuitState::HalfOpen(_)) {
            *state = CircuitState::Closed;
        }
    }

    /// A panic while holding this lock elsewhere must not wedge the breaker
    /// shut forever -- recover the (possibly stale but still usable) state
    /// instead of propagating the poison.
    fn lock_state(&self) -> MutexGuard<'_, CircuitState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Leave to make one call. `HalfOpen` rejects everything until its trial
/// reports back, and a future can be dropped at any await (a caller's
/// timeout, a disconnected client), so the report can't depend on the call
/// reaching its end: dropping an unsettled trial reopens the breaker.
struct Admission<'a> {
    breaker: &'a CircuitBreaker,
    unsettled_trial: Option<Arc<Pulse>>,
}

impl Admission<'_> {
    fn settle<T>(mut self, result: &Result<T>) {
        self.unsettled_trial = None;
        match result {
            Ok(_) => self.breaker.record_success(),
            Err(err) if is_final(err) || is_contended(err) => self.breaker.record_rejection(),
            Err(_) => self.breaker.record_failure(),
        }
    }
}

impl Drop for Admission<'_> {
    fn drop(&mut self) {
        if let Some(trial) = &self.unsettled_trial {
            self.breaker.abandon_trial(trial);
        }
    }
}

impl Admission<'_> {
    /// [`Self::settle`] for a delete. Keys left unconfirmed are never a
    /// success: a failure if the store failed and another attempt may work, and
    /// otherwise, like a request the driver knows can't succeed, neither.
    fn settle_delete(mut self, result: &Result<DeleteOutcome>, transient: &TransientDeletes) {
        match result {
            Ok(outcome) if !outcome.all_confirmed() => {
                self.unsettled_trial = None;
                match transient.has_failed {
                    true => self.breaker.record_failure(),
                    false => self.breaker.record_rejection(),
                }
            }
            _ => self.settle(result),
        }
    }
}

/// One independent path through [`ThrottledBackend`]: its own concurrency
/// budget *and* its own circuit breaker.
///
/// The breaker belongs to the lane, not to the layer, because reads and
/// writes fail for different reasons and must not take each other down: a
/// storage backend refusing writes (quota, a read-only window, a bad
/// credential on the write path) is still perfectly able to serve reads, and
/// a shared breaker turned those write failures into fail-fast errors on
/// every read -- and vice versa. Per-lane, a sick write path opens only the
/// write breaker and reads keep flowing.
struct Lane {
    /// Names the lane in the fail-fast error, so an open breaker says which
    /// path is actually down instead of just "the backend".
    name: &'static str,
    permits: Permits,
    breaker: CircuitBreaker,
}

impl Lane {
    fn new(name: &'static str, max_concurrent: usize, breaker: CircuitBreakerConfig) -> Self {
        Lane {
            name,
            // This limit comes straight from a config file: zero would leave
            // every call waiting forever.
            permits: Permits::new(max_concurrent.max(1)),
            breaker: CircuitBreaker::new(breaker),
        }
    }

    /// [`CircuitBreaker::admit`], with the error an open breaker fails with.
    fn admit(&self, pulse: &Arc<Pulse>) -> Result<Admission<'_>> {
        self.breaker.admit(pulse).ok_or_else(|| {
            unsent(format!(
                "circuit breaker open for {}: too many recent failures, failing fast",
                self.name
            ))
        })
    }
}

/// Bounds real network concurrency and measures the error rate, both split
/// per `Lane` (reads, writes, listings) so the three don't block each
/// other. The permit for one call is held only for the duration of that one
/// call -- acquired after entering this layer, released before returning --
/// so it's `RetryBackend`'s job (outside this layer) to decide whether to
/// call again, not this layer's.
///
/// A call that nobody goes on with, left halfway in a runtime that isn't
/// driven any more, loses its permit once another one waits for it, within
/// about a second. If it is gone on with after all, it ends without one.
///
/// [`Backend::get_stream_to`] is the one call whose length its consumer
/// decides. At most half the read permits are held that way; past that, and
/// whenever the read breaker isn't closed, the object is copied through a
/// temporary file, so that the permit is released at the driver's pace.
pub struct ThrottledBackend {
    pub(crate) inner: Arc<dyn Backend>,
    reads: Lane,
    writes: Lane,
    lists: Lane,
    /// Downloads that may hold a read permit at their consumer's pace.
    #[cfg(feature = "streaming")]
    direct_streams: Permits,
}

impl std::fmt::Debug for ThrottledBackend {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ThrottledBackend").field("inner", &self.inner).finish()
    }
}

impl ThrottledBackend {
    pub fn new(inner: Arc<dyn Backend>, config: &ResilienceConfig) -> Self {
        // Each lane gets its own breaker built from the same config: the
        // thresholds are shared policy, the failure counting is not.
        ThrottledBackend {
            inner,
            reads: Lane::new("reads", config.max_concurrent_get, config.circuit_breaker),
            writes: Lane::new("writes", config.max_concurrent_put, config.circuit_breaker),
            lists: Lane::new("listings", config.max_concurrent_list, config.circuit_breaker),
            // Zero with a single permit, which is never left to a consumer.
            #[cfg(feature = "streaming")]
            direct_streams: Permits::new(config.max_concurrent_get / 2),
        }
    }

    async fn guarded_delete(
        &self,
        call: impl std::future::Future<Output = Result<DeleteOutcome>>,
    ) -> Result<DeleteOutcome> {
        let pulse = Pulse::new();
        let guarded = async {
            let lane = &self.writes;
            let admission = lane.admit(&pulse)?;
            let _permit = lane.permits.acquire(&pulse).await;
            let (result, transient) = watch_delete(call).await;
            admission.settle_delete(&result, &transient);
            result
        };
        pulse.follow(guarded).await
    }

    async fn guarded<T>(&self, lane: &Lane, call: impl std::future::Future<Output = Result<T>>) -> Result<T> {
        let pulse = Pulse::new();
        let guarded = async {
            let admission = lane.admit(&pulse)?;
            let _permit = lane.permits.acquire(&pulse).await;
            let result = call.await;
            admission.settle(&result);
            result
        };
        pulse.follow(guarded).await
    }
}

#[async_trait::async_trait]
impl Backend for ThrottledBackend {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    /// Forwards the capability: this layer only observes traffic, so a call
    /// that goes straight to the inner backend loses its concurrency permit and circuit breaker and nothing
    /// else -- see [`Backend::as_atomic`] for the layers where that
    /// trade-off would not be acceptable.
    fn as_atomic(&self) -> Option<&dyn crate::atomic::AtomicBackend> {
        self.inner.as_atomic()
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
        self.guarded(&self.writes, self.inner.hides_nested_keys()).await
    }

    fn evict(&self, key: &str) {
        self.inner.evict(key);
    }

    async fn get(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.guarded(&self.reads, self.inner.get(key)).await
    }

    async fn get_uncached(&self, key: &str) -> Result<(Vec<u8>, Option<String>)> {
        self.guarded(&self.reads, self.inner.get_uncached(key)).await
    }

    async fn put_cas(&self, key: &str, body: Vec<u8>, expected_etag: Option<&str>) -> Result<Cas> {
        self.guarded(&self.writes, self.inner.put_cas(key, body, expected_etag))
            .await
    }

    async fn delete(&self, key: &str) -> Result<DeleteOutcome> {
        self.guarded_delete(self.inner.delete(key)).await
    }

    async fn delete_many(&self, keys: &[String]) -> Result<DeleteOutcome> {
        self.guarded_delete(self.inner.delete_many(keys)).await
    }

    async fn delete_cas(&self, key: &str, expected_etag: &str) -> Result<Cas> {
        self.guarded(&self.writes, self.inner.delete_cas(key, expected_etag))
            .await
    }

    async fn list_page(&self, prefix: &str, after: Option<&str>, limit: usize) -> Result<crate::backend::ListPage> {
        self.guarded(&self.lists, self.inner.list_page(prefix, after, limit))
            .await
    }
    async fn list_prefix(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        self.guarded(&self.lists, self.inner.list_prefix(prefix)).await
    }

    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.guarded(&self.reads, self.inner.get_range(key, offset, len)).await
    }

    #[cfg(feature = "streaming")]
    async fn put_stream(&self, key: &str, source: &Path) -> Result<()> {
        self.guarded(&self.writes, self.inner.put_stream(key, source)).await
    }

    #[cfg(feature = "streaming")]
    async fn get_stream(&self, key: &str, dest: &Path) -> Result<()> {
        self.guarded(&self.reads, self.inner.get_stream(key, dest)).await
    }

    #[cfg(feature = "streaming")]
    async fn get_stream_to(&self, key: &str, dest: &mut (dyn AsyncWrite + Send + Unpin)) -> Result<()> {
        let lane = &self.reads;
        let pulse = Pulse::new();
        // All or nothing and without waiting, so no slot is held while queuing.
        if let Some(_slot) = self.direct_streams.try_acquire(&pulse)
            && let Some(_permit) = lane.permits.try_acquire(&pulse)
            && let Some(admission) = lane.breaker.admit_closed()
        {
            let mut dest = WatchedWriter::new(dest);
            let result = pulse.follow(self.inner.get_stream_to(key, &mut dest)).await;
            // The writer's failure says nothing about the backend, and after a
            // consumer's pace neither does an outcome that finds the breaker
            // opened by newer calls.
            if !dest.failed && lane.breaker.admit_closed().is_some() {
                admission.settle(&result);
            }
            return result;
        }
        crate::backend::get_stream_through_file(self, key, dest).await
    }
}

#[cfg(test)]
#[path = "../tests/unit/resilience.rs"]
mod tests;
