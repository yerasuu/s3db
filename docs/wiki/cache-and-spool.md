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

Layers, outermost first: `MeteredBackend -> SpooledBackend -> CachedBackend -> RetryBackend -> ThrottledBackend ->
driver` (metrics, write queue, cache, retry, throttle with circuit breaker). The spool is
added for every backend that isn't `local`, so `stack.spool` is `None` there.

| `ResilienceConfig` | Default |
|---|---|
| `local_dir` | `./local` |
| `max_queued_bytes` | 256 MiB, for the [write spool](#write-spool); not zero |
| `max_concurrent_get` / `_put` / `_list` | 64 / 32 / 16 |
| `max_retries`, `base_backoff` | 4, 100 ms |
| `circuit_breaker` | opens after 5 failures for 10 s |
| `cache` | see below |

Reads, writes and listings each have their own concurrency budget and breaker. A `Cas::Conflict` is never retried.
A call left halfway in a runtime that nobody drives any more (one of a single thread, after its `block_on` returned) loses
its place in that budget to those that wait, within about a second, and the breaker takes another call for its trial. It
still ends if that runtime is driven again.

**An `Err` from a conditional write may still have been applied.** The S3/R2 driver gives `put_cas` and `delete_cas` a
single attempt. `RetryBackend` (part of the stack above) retries and re-reads to recognise its own write; with the bare
driver from `build_backend`, re-read before retrying. If an attempt gets no answer and a later one is refused for good
(a credential revoked in between), `RetryBackend` reads the key back: `Cas::Ok` if it holds what was written, otherwise
`ErrorKind::Unconfirmed`, not `Refused`. From it, `Refused` means that nothing was done. If the later one finds
another value there, `put_cas` returns `Cas::Conflict`, though the write may have landed and been replaced since.
A `delete_cas` that is repeated and finds the key gone is `Unconfirmed` too: it may have deleted it, or somebody else. That
version is gone in any case, so read the key and go on if it isn't there; just don't count the delete as yours.
The same if it finds another version there: somebody may have replaced the one you named, or created the key after your
delete. **Don't read the new etag and delete again** unless that one may go too. `Collection::delete`, `clear_expiry` and
the releases of an index stop there with `Unconfirmed` and keep what they find; a delete of an entry stays owed, and
`gc::sweep` settles it without touching the new entry.
`Collection` and `Singleton` [find out or say so](entities-and-collections.md); over `put_cas` itself, `put_json` and
`SecondaryIndex::put_raw`, look before deriving a change again.
The same goes for `delete_many`, with the bare driver too. An `Ok` from it isn't enough: when a request fails after
others of the same call, its keys only count as unconfirmed, so call `ensure_complete` on the outcome.

**A repeated creation can bring back a deleted key**, if the first attempt landed without an answer and somebody else
deleted the key before the next one. `Collection::put` looks in the history of the entry first, and then leaves it
deleted. Over any other key, and after a delete that keeps no copy, nothing tells.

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

**Upgrading from 0.6.3 or older with a `disk` cache:** those versions wrote their files straight into the cache `dir`.
They are no longer removed, so delete them by hand once; the `s3db-cache-*` subdirectories are the current cache's.

With `CacheBacking::redb` some 8 MiB of the file are kept in memory. It is never synced: a cache always starts empty, so
nothing in the file is read after a crash or a restart. If a read or write of it fails, as on a full disk, or gives back
other bytes than were stored, the cache starts again empty in a new file; reads go to the store meanwhile.
`CacheBacking::disk` syncs nothing either, and drops only the object whose file can't be read or has changed.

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

A write through the stack reaches the store or returns an error, and **one that returned an error is never applied
later**. (It may have been applied already, if only the answer was lost.) One that you give up on, with a timeout around
it for instance, does go on to its end in the background: it may land, and `forget_key` waits for it. While those take
256 MiB of memory, others fail with `ErrorKind::Overloaded`. The same goes for `put_stream`, which keeps reading its
file, for batches and for deletes. Those without a condition could land over a later change, so until one that you gave up
on ends, other changes of its keys through the same backend wait for it. **Whatever removes a key waits too**, for any
write of that key that you gave up on, or the entry would be back once it lands: `delete`, `delete_cas`,
`Collection::delete`, `Blob::delete`, the releases of an index, sweeps, also if they find nothing there yet.
`clear_expiry` doesn't wait: it leaves a record that keeps the deadline from landing.
What removes by prefix (`delete_prefix`, `MultiIndex::clear`, `delete_backup`, `forget_deleted_history`,
`Database::destroy`) waits for the creations of keys under that prefix, which no listing shows yet. So do the
`clear_unhashed` of an index and `ShardedIndex::complete_rebalance`, for the creations in the layout they empty. With no
such write, nobody waits. Whoever waits fails with
`ErrorKind::Conflict` after some 5 seconds if nobody goes on with the call: its future isn't polled any more, or its
runtime isn't driven, as one of a single thread once its `block_on` returns.

**Shutting a runtime down cuts off the writes on their way in it, and the store may still apply them**, for up to 31
minutes. Until then these fail with `ErrorKind::Conflict` through that backend, with nothing sent:

- `forget_key`: one of them may be sealed under the key.
- Any other change of a key that a `delete`, a `put_stream` or a batch with a delete was cut off at, as it could be undone
  without a sign. Only deleting it again (`delete`, `delete_many`, `delete_cas`) works after a cut-off `delete`, since the
  key ends without a value in any order. `recover_pending` leaves the queued writes of the key for later.
- Whatever removes a key that a creation (a `put_cas` without an etag) was cut off at, as it would bring the key back. Other
  `put_cas` of it work. One that was replacing a version, or a `delete_cas`, keeps nothing from being removed.
- What removes by prefix, if a creation, a `put_stream` or a batch that creates something was cut off at a key under it.
  Those of other keys don't count. The same goes for `clear_unhashed` and `complete_rebalance`, and the old layout.
- A `put_stream` or a batch with a delete of a key that any write was cut off at.

Transactions don't wait, and aren't refused, to take back their own locks and writes: one that lands late is found by the
next `recover_stale` or `recover_stale_updates`.

The `s3` and `r2` drivers do much the same, with or without this stack, for requests that got no answer because the network
failed: see [Requests without an answer](configuration-and-backends.md#requests-without-an-answer).

Reads and other keys go on as always. Backends that share the spool directory know of those writes too, in other
processes and after a restart: they are noted in its `unanswered` directory, see
[Requests of other processes](configuration-and-backends.md#requests-of-other-processes). Other machines, other directories
and whoever comes after a process that was killed don't, and aren't kept from writing. So wait for the writes to end
before shutting down, or for those 31 minutes before you change the same keys or forget a key from there.

For a write that is better late than refused there is a separate call, `enqueue`, with a weaker promise:

```rust
use s3db::{CompressionStrategy, ErrorKind, RecoveryReport};

let spool = stack.spool.as_ref().unwrap(); // or SpooledBackend::new(raw.clone(), "data/spool")
let key = "audit/2026-12-29/7.bin";
let sealed = cipher.seal(key, b"line", CompressionStrategy::None)?; // it stores the bytes as given
match spool.enqueue(key, sealed, None).await {
    Ok(()) => {} // on this disk, not in the store yet
    Err(error) if ErrorKind::of(&error) == ErrorKind::Overloaded => {} // full: nothing was queued
    Err(error) => return Err(error),
}
let report: RecoveryReport = spool.recover_pending().await?; // delivers it
```

What `enqueue` promises, and what it doesn't:

- **Accepted, not confirmed.** It returns once the write is on local disk (`fsync`), and sends nothing. If that disk is
  lost before the delivery, so is the write. Nobody reads it until then, not even this process.
- It is delivered **only when you call `recover_pending`**, at startup and periodically.
- It is conditional, like `put_cas`: `None` creates the key, `Some(etag)` replaces that version. The condition is checked
  on delivery. If somebody else has written the key by then, nothing is replaced and the write is set aside as a file
  in the `rejected` directory, with a warning. Look at `set_aside` in the report: somebody has to deal with those files.
  One with more than a write of the queue can take (`max_queued_bytes`, or its default if that is higher) isn't read, and
  `forget_key` refuses while it is there.
- **A queued creation can bring back a deleted key.** If a delivery got no answer, the write stays queued; if it had
  landed, and the key is then deleted from another machine or through another spool directory, the next sweep creates it
  again. Where that matters use `put_cas`, or delete through a backend that shares the directory. Updates can't do this.
- It has a limit for the whole directory, and then returns `ErrorKind::Overloaded`: 256 MiB, or what you set in
  `ResilienceConfig::max_queued_bytes` or `SpooledBackend::with_max_queued_bytes`. The files of other processes count
  whole, some 70 KiB each to begin with, and may not shrink once delivered. A write takes the size of its body and some
  100 bytes more.
  A write that alone is over the limit is `ErrorKind::InvalidInput`: trying again wouldn't help.
  **Use the same value in every process that shares the directory.** Each goes by its own: with different ones the
  directory can grow up to the highest, and the processes with a lower one are refused meanwhile.
- It stores one object. The history, index claims and creation time that go with an entry of a `Collection` aren't
  written, not on delivery either.
- **Until it is delivered, whatever reads the store doesn't see it:** `get`, `exists`, listings and queries, a
  `ReadSnapshot`, `backup_collection`, `backup_blobs` and `reindex`. Call `recover_pending` before a backup or a `reindex`
  that has to include it. `migrate_entries` fails with `ErrorKind::Conflict` while an entry has something queued, and so do
  `restore_collection` and `restore_blobs` without `OnExisting::Overwrite` if one is queued to be created there.
- It refuses the keys this crate keeps its own state in (`.conf/encryption.json`, tombstones, deadlines, copies of
  history, the rows and the log of a database and the like) with `ErrorKind::InvalidInput`.

If the disk of the queue is full or fails:

- The call that finds it returns the error, and the next one opens the file again: it works as soon as the disk does, with
  nothing to restart. No other process can take the queue meanwhile.
- **`ErrorKind::Unconfirmed` from `enqueue`** means that the write may be queued or not. You can queue it again
  with the same bytes: a sweep that finds both applies them once. After any other error it isn't queued.
- If the file of the queue is gone from its directory, `enqueue` fails with `ErrorKind::Config`. Put it back, or make a new
  `SpooledBackend`.

More on the queue:

- Of several updates queued for one key, the last one accepted stays, also between processes that share the directory
  and after a restart. Of several creations, the first one delivered stays and the rest are set aside. The `order`
  directory in the spool keeps track: don't delete it while anything is queued. It has a log for each key with queued
  writes, with that key in it and the sealed body of each creation of up to 4 KiB, which is compacted as it grows. A write queued with the etag of a version that no queued write expected, long
  replaced by others, may then be set aside instead of going over them, as it would be once the queues had been empty.
- What is queued for a key is dropped when the key is deleted through any backend that shares the directory, also if it
  was only queued and there was nothing to delete yet: `Collection::delete` (with no copy kept, so `restore` can't bring
  it back), `Blob::delete`, `expire_due`, `release` and the rest. If the delete fails, it stays queued.
  - If nothing is at the key, and the spool can't drop what is queued (its disk fails, or its counter is damaged), the
    removal fails with `ErrorKind::Unconfirmed`: call it again.
  - `delete_cas` and `delete_object_cas` drop nothing if they delete nothing. `release_if_held_by`, `release_if_unused` and
    `release_<field>` drop the claims of that holder, whichever process queued them, and leave those of others. If they
    can't tell whose claim another running process has queued (over 4 KiB, or of 0.8.x), they fail with
    `ErrorKind::Conflict`: call `recover_pending` there, or `release`, which drops them all.
  - If a `Collection::delete`, or another delete of the version a key has, gets no answer or its process dies, a creation
    queued before it is set aside in `rejected` once the key has nothing: it could undo the delete, which
    `retry_pending_purge` or `gc::sweep` may have finished by then.
- Whatever removes a key, or all under a prefix, waits for a `recover_pending` of the same backend that is delivering a
  write to it at that moment, also one that a process that is gone had queued. The other way round, `recover_pending`
  doesn't wait: it leaves the writes of a key that is being removed for the next sweep, and counts them in `still_pending`.
  Other keys aren't held up. A delivery by another process isn't waited for: nobody here can tell that it is going on.
- So is what is queued for the keys under a prefix, once `delete_prefix` or `MultiIndex::clear` has removed all there is
  under it: also in the queue of another process, or of one that is gone. If the spool can't record that (its disk fails, or
  its counter is damaged) the removal fails with `ErrorKind::Unconfirmed`: call it again. What is queued later is delivered.
- `clear_unhashed` and `ShardedIndex::complete_rebalance` don't drop what is queued for the old layout of an index: the
  first counts it in `unconfirmed`, and the second fails with `ErrorKind::Conflict`. Call `recover_pending` and then those
  again, the first in the process that queued it if that is running. They only miss what a running 0.8.x has queued, and
  log a warning if there may be any.
- The report has `resolved`, `still_pending`, `set_aside` and `skipped_files` (files another process holds, or younger
  than a minute). Nothing is left only when `still_pending` and `skipped_files` are both zero.
- A write the store can never hold (key too long) is set aside as well. Each file in `rejected` is JSON, with the key,
  the expected etag and the value; nothing delivers or deletes it. If it is still wanted, store it with `put_cas`, under
  the etag the key has now, and delete the file.
- `s3`/`r2` backends may share a spool directory, also inside a decorator of yours that forwards `max_list_bytes`. Any
  other backend needs its own, and so does a decorator that changes the keys or the bodies, or has several drivers in it.
- A queued creation that had landed is not brought back after a `Collection::delete` as long as history still holds
  its value, so let `GcConfig::history_max_age` outlast the time writes may stay queued.
- The files set aside stay sealed under the data key; `key_rotation::reencrypt` moves them to a new one. Each
  keeps its owner and group, and the call fails on a file where it can't give them.
- The queue affects [key rotation](encryption-and-key-rotation.md#key-rotation). The `spool` rustdoc has the details.

### Coming from 0.8.x

Up to 0.8.1 every failed write was queued. Two things to do:

- **Look for code that counted on it.** A write that fails is now yours to repeat, or to `enqueue`.
- **Before upgrading, call `recover_pending` with 0.8.x** until `still_pending` and `skipped_files` are zero, if you want
  what is queued delivered. What is left there is not applied by the new version, because its callers were told that it
  had failed: `recover_pending` sets it aside in `rejected`, unless it had landed or its key is known to have been
  deleted since. Nothing is lost, but somebody has to look at the files. Upgrade every process that shares the
  directory.

The new version stores what it queues in another form, and still reads the old one. 0.8.x can't read the new one: it
reports those writes as still pending and leaves them there. So to go back to 0.8.x, call `recover_pending` with the new
version first, until nothing is left.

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
let clock = probe.clock(); // is_skewed(): see "A wrong clock"
```

`HealthProbe::clock` says whether [a clock is wrong](history-ttl-gc.md#a-wrong-clock), with no request of its own.

`WriteCoalescer::write_confirmed` answers all the calls for a key within the window with one `put_cas` of the last
value, so call it from several tasks at once: a loop that awaits each call joins nothing. After an error the value may
have been stored (only the reply was lost), and is never stored later. It takes any key, also one that MinIO would
[leave out of listings](configuration-and-backends.md#looking-for-hidden-entries).
The calls for a key are stored in the runtime of the first one. If nobody drives that any more, another call goes on with
it in its own, and those whose value was already being sent get `ErrorKind::Unconfirmed`.
