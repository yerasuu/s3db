# Errors

[Wiki index](README.md)

Fallible calls return `anyhow::Error`. The text is for people and changes between versions; branch on
`ErrorKind::of`, which reads the class from anywhere in the error chain.

```rust
use s3db::ErrorKind;

fn status(err: &anyhow::Error) -> u16 {
    match ErrorKind::of(err) {
        ErrorKind::InvalidInput => 400,
        ErrorKind::NotFound => 404,
        ErrorKind::Conflict => 409,
        ErrorKind::Unconfirmed | ErrorKind::Unavailable => 503,
        _ => 500,
    }
}
```

| `ErrorKind` | Meaning |
|---|---|
| `InvalidInput` | the call is at fault (bad name, value, argument, write through a read-only handle); nothing written |
| `Config` | passphrase, mode, bucket or settings don't match; data from a newer version; wrong local engine; a sweep on a machine whose [clock is ahead](history-ttl-gc.md#a-clock-that-is-ahead); a write to a directory on a file system that can't keep it safe |
| `NotFound` | what was asked for isn't stored (reads that can answer `None` don't use it) |
| `Conflict` | a lease, a snapshot, a run or a value held by someone else; reading again and retrying may work. Or an earlier request for the key [got no answer](configuration-and-backends.md#requests-without-an-answer) and could undo this one: the text says when to retry |
| `Refused` | this will be turned down again: key too long, unsupported operation, bad credential, a database of `s3db::db` that the call would break, or one that was [destroyed](databases.md#delete-a-database) |
| `Unconfirmed` | no answer or no confirmation: the write or delete may or may not have happened. Retry later, but not an `update` that mustn't be applied twice: [see there](entities-and-collections.md#read-modify-write) |
| `Unavailable` | the store couldn't be reached in time and nothing was sent: nothing is written, nor will be. Retry later. Only `s3db::db` gives it |
| `Overloaded` | a local limit is reached, such as the queue of `SpooledBackend::enqueue`, that of the commits of a `Database`, or its [memory for rows that aren't flushed](databases.md#when-nobody-flushes), or [that of a `Table`](lsm-tables.md#rows-that-arent-flushed): nothing was accepted. Retry later |
| `Corrupt` | stored data can't be authenticated or decoded (damaged, replaced, other key, wrong schema) |
| `Other` | not classified, e.g. a plain I/O or network error |

The enum is `#[non_exhaustive]`.

## Commits of `s3db::db`

What a database is, and how to use one: [databases](databases.md).

`Database::commit`, `create_table` and `flush` take a timeout and end in one of three ways:

| Result | Is it stored? |
|---|---|
| `Ok` | yes, for good |
| an error of any class but `Unconfirmed` | no, and it never will be |
| `Unconfirmed` | not known: it may be, or may still arrive |

The third one has an `Unknown` in it, which `Database::settle` turns into a yes or a no:

```rust
use s3db::db::{Batch, Database, Unknown};
use std::time::Duration;

/// Whether `batch` is stored.
async fn is_committed(database: &Database, batch: Batch) -> anyhow::Result<bool> {
    let timeout = Duration::from_secs(10);
    let Err(error) = database.commit(batch, timeout).await else {
        return Ok(true);
    };
    match error.downcast_ref::<Unknown>() {
        Some(unknown) => database.settle(unknown, timeout).await,
        None => Err(error),
    }
}
```

- To ask later, or from another process, keep `Unknown::lsn`, `Unknown::record` and `Unknown::digest` and build it again
  with `Unknown::new`.
- `settle` closes the question: after a `false` the commit can't arrive any more. Asked of the handle that sent it, it
  may send it again, and answer `true`.
- **An error of `settle` never means that the commit isn't stored.** While it can't tell, it is `Unconfirmed` with the
  same `Unknown`, also if the store refuses the read.
- If something altered the record in the store, which can go unnoticed only without encryption, `settle` never says that
  the commit is stored: it is `Unconfirmed` for good, and the text says why. Read the rows to see what is there.
- `Conflict` is a condition of the batch (`require_absent`, `require_version`) that doesn't hold. Read the row again with
  `Database::latest`, and build another batch from it.
- `flush` only moves rows that are stored already, so none is lost however it ends, and calling it again is always fine.
- `checkpoint` and `trim` commit nothing, so they take no timeout, and none of their errors has an `Unknown`. Call them
  again. After an error `trim` may have dropped part of the log, and no row is lost.
- `Snapshot::get` reads flushed rows from the store, and those of a batch over 64 KiB. If it can't, it is an error and
  never `None`: `Corrupt` if an object is damaged or missing, `Unconfirmed` if the store kept failing, and `Conflict` if
  the snapshot is so old that what it needs was deleted. Take another snapshot then.
- Every call that may need the store has to be made in a tokio runtime with its timers enabled (`enable_time` or
  `enable_all`). Outside of one it is `InvalidInput` and does nothing. If the runtime is shut down it is `Unconfirmed`, or `Unavailable` for a commit that wasn't sent.
- Don't repeat a commit that ended `Unconfirmed` without settling it, unless writing it twice is fine.
- Dropping the call before it returns is like running out of time, without the error that tells which.

## Things that are not errors

- `Cas::Conflict` from a conditional write, and `false` from a claim.
- Incomplete passes. `gc::sweep`, `MaintenanceScanner::run`, `expire_due`, `reindex`, `reencrypt`,
  `Blob::sweep_*`, `delete_prefix`, `migrate_entries`, `recover_pending` and `compat::apply` return `Ok` with a report
  that says what was left. **Check `is_complete()`** (`is_clean()` for migrations; the pending counts of
  `RecoveryReport`; `failures` of `ExpiryReport`). Their `unreadable` fields hold `UnreadableObject { key, kind,
  error }`.
- Lists of damaged or left objects in those reports are `s3db::Capped`: the first 1000 are in `kept()`, and `omitted()`
  says how many more there were, so that no number of damaged objects takes up the memory of a pass or keeps it from
  finishing. `is_empty()`, `total()` and `is_complete()` count them all. Deal with those it kept and run the pass again to
  see the others. The lists of `reencrypt` and `scan_key_usage` have every object: they hold no more than the listing of
  the bucket did, which [`max_list_bytes`](configuration-and-backends.md#s3-parameters) limits.
- `DeleteOutcome` from `Backend::delete`: `confirmed < attempted` means keys may still be there.
  `.ensure_complete()?` turns that into an error.

## Helpers

- `s3db::backend::is_permanent(&err)`: retrying this request can't succeed. `false` promises nothing.
- `s3db::error::is_undecodable(&err)`: the object opened but isn't a value of the requested type, so a listing can
  skip just that one. Don't skip other `Corrupt` errors: under a wrong key every object looks like that.
- `ErrorKind::tag(err)`: classify errors of your own layer or backend.

## Error text is sensitive

Errors and reports quote entry names and object keys, and under `Segment::Raw` or `Base64` an index key holds the
indexed value (Base64 is reversible), and a rejected name or value may be quoted as it was given. This is on purpose,
so that a failure says what it is about. Don't log them or show them to whoever made a request if those are private.
The library's own log lines (through
`tracing`) leave names out above debug level; the `s3db::detail` target has the whole error at debug level.
