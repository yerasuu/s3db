# Cache, spool and resilience

[Wiki index](README.md)

## The stack

```rust
use s3db::{CacheConfig, InMemoryMetrics, ResilienceConfig, build_resilient_backend};
use std::{sync::Arc, time::Duration};

let metrics = Arc::new(InMemoryMetrics::default());
let config = ResilienceConfig::default()
    .with_local_dir("data/local".into())
    .with_cache(CacheConfig::default().with_ttl(Duration::from_secs(5)));
let stack = build_resilient_backend(raw.clone(), config, metrics.clone()); // `raw`: from `build_backend`

if let Some(spool) = &stack.spool {
    let report = spool.recover_pending().await?; // at startup and periodically
    println!("{} still pending, {} files skipped", report.still_pending, report.skipped_files);
}
let backend = stack.backend; // use this everywhere
println!("{}", metrics.render_prometheus());
```

Layers, outermost first: metrics, write spool, cache, retry, throttle with circuit breaker, driver. The spool is
added for every backend that isn't `local`, so `stack.spool` is `None` there.

| `ResilienceConfig` | Default |
|---|---|
| `local_dir` | `./local` |
| `max_concurrent_get` / `_put` / `_list` | 64 / 32 / 16 |
| `max_retries`, `base_backoff` | 4, 100 ms |
| `circuit_breaker` | opens after 5 failures for 10 s |
| `cache` | see below |

Reads, writes and listings each have their own concurrency budget and breaker. A `Cas::Conflict` is never retried.
`MetricsRecorder` (two methods, `counter` and `gauge`) connects your own metrics system.

## Cache

| `CacheConfig` | Default |
|---|---|
| `max_entries` | 10,000 |
| `max_bytes` | 256 MiB (`None`: unbounded) |
| `ttl` | 30 s |
| `backing` | `Memory`; also `CacheBacking::disk(dir)`, `CacheBacking::redb(dir)` |

It holds sealed bytes, never plaintext. **Reads can be stale across processes** for up to `ttl`: it doesn't know about
writes made elsewhere. A CAS write on a stale etag still conflicts, but don't decide anything (a permission check, a
check before an unconditional delete) on a plain `get`: use `Backend::get_uncached`, `evict`, a backend without this
cache, or `ttl_ms = 0`.

Two other caches, both opt-in:

```rust
use s3db::{CacheConfig, RequestCache, TypedCache};

// Lives for one request: build, use, drop.
let request: Arc<dyn Backend> = Arc::new(RequestCache::new(backend.clone()));

// Decrypted values of one collection; you invalidate it on writes.
let typed: TypedCache<Note> = TypedCache::new(CacheConfig::default());
let value = match typed.get("a") {
    Some((value, _etag)) => value,
    None => {
        let read = typed.begin_read("a"); // before reading
        let (value, etag) = NOTES.get::<Note>(backend.as_ref(), &cipher, "a").await?;
        let value = Arc::new(value.unwrap_or_default());
        read.insert(value.clone(), etag);
        value
    }
};
typed.invalidate("a");
```

## Write spool

`SpooledBackend` records each write on local disk before sending it. What a crash or an outage left is delivered
**only when you call `recover_pending`**.

```rust
use s3db::{RecoveryReport, SpooledBackend};

let spool = SpooledBackend::new(raw.clone(), "data/spool");
let report: RecoveryReport = spool.recover_pending().await?;
```

- **An error doesn't mean that the write won't land**: a later `recover_pending` may still deliver it.
- It is dropped if the key has been written or deleted since through any backend that shares the spool directory.
- **Known limit, left for 0.9.0:** a queued creation can bring back a key that was deleted meanwhile from another
  machine, or by a process with another spool directory. The store can't tell it from a creation that never arrived.
  Queued updates are safe: they need the version they were to replace.
- A queued creation never replaces a value, so unique index claims hold. If its key is taken by then, whoever took it,
  the creation is set aside in the `rejected` directory, with a warning.
- Of several updates queued for one key, the last one asked for stays, also between processes that share the directory
  and after a restart. The `order` directory in the spool keeps track: don't delete it while anything is queued.
- A queued update never replaces what somebody else stored meanwhile: it is dropped, with a warning in the log.
- The report has `resolved`, `still_pending`, `set_aside` and `skipped_files` (files another process holds, or younger
  than a minute). Nothing is left only when `still_pending` and `skipped_files` are both zero.
- A write the store can never hold (key too long) is set aside as well. Each file in `rejected` is JSON, with the key
  and the value, for you to deal with; nothing delivers or deletes it.
- **Not queued:** deletes, transactions, migrations, key rotation, backup and restore, expiry deadlines, tombstones,
  `Blob::put`, shard rebalancing, LSM flushes and leases, snapshot leases, `.conf/encryption.json` and
  `.conf/index-hash.json`. If one of those fails, call it again.
- `s3`/`r2` backends may share a spool directory; any other backend needs its own.
- The spool affects [key rotation](encryption-and-key-rotation.md#key-rotation). See the `spool` rustdoc for the
  cases where a replay can bring back a deleted key.

## Other helpers

```rust
use s3db::{CompressionStrategy, HealthProbe, WriteCoalescer};

// Join frequent writes of one key. It stores the bytes as given: seal them first.
let coalescer = WriteCoalescer::new(raw.clone(), Duration::from_millis(50));
let key = "counters/c.bin".to_string();
let sealed = cipher.seal(&key, b"42", CompressionStrategy::None)?;
// Returns once stored. `Cas::Conflict`: another process wrote meanwhile, and its value stays.
let outcome = coalescer.write_confirmed(key, sealed).await?;

// A readiness check that reaches the store: don't give it a caching backend.
let probe = HealthProbe::new(raw.clone());
let ready = probe.ready().await;
```

`WriteCoalescer::write_confirmed` answers all the calls for a key within the window with one `put_cas` of the last
value, so call it from several tasks at once: a loop that awaits each call joins nothing. After an error the value may
have been stored (only the reply was lost), and is never stored later.

`WriteCoalescer::write` is deprecated. It returns before anything is stored, loses the value if the process dies, and
overwrites what other processes stored, however much newer. If you still use it, call `flush_all` before exiting and
don't exit on its error.
