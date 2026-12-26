# Transactions

[Wiki index](README.md)

S3 has no multi-object transaction; `s3db` builds two protocols out of conditional writes. On the `redb` engine both
use one native transaction instead.

| Call | Writes | Result |
|---|---|---|
| `txn::run` | creates only | `Cas::Conflict` if any key already exists; nothing left behind |
| `run_update` | creates and updates | `UpdateReport` |

**Transactions keep no history** and record no creation time: replaced values are gone, and a
[snapshot](history-ttl-gc.md#point-in-time-reads) opened earlier sees the new ones.

## Create-only batches

```rust
use s3db::{SecondaryIndex, Segment, txn};
use s3db::txn::TxnOp;
use std::time::Duration;

let by_title = SecondaryIndex::new("notes.index", "title", Segment::Raw);
let ops = vec![
    TxnOp::create(NOTES.key("t1")?, &note)?,
    by_title.claim_op("hello", &"t1".to_string())?,
];
let outcome = txn::run(b, &cipher, ops).await?;

// At startup and periodically: roll back what a crashed process left.
let rolled_back = txn::recover_stale(b, &cipher, Duration::from_secs(300)).await?;
```

`txn::run_with_publisher` also sends a `ChangeEvent` per write to a `ChangePublisher`, only after the whole batch
committed (delivery is fire-and-forget). `Entity::create_op`, `<field>_claim_op` and `MultiIndex::add_op` build ops
for derived entities and indexes.

## Batches with updates

```rust
use s3db::{UpdateOp, UpdateState, recover_stale_updates, run_update};

let (_, etag) = NOTES.get::<Note>(b, &cipher, "t1").await?;
let ops = vec![
    UpdateOp::update(NOTES.key("t1")?, &Note { text: "new".into() }, etag.as_deref().unwrap())?,
    UpdateOp::create(NOTES.key("t2")?, &note)?,
];
let report = run_update(b, &cipher, ops).await?;
assert!(report.is_committed());

recover_stale_updates(b, &cipher, Duration::from_secs(300)).await?;
```

`report.state` is `NotApplied` (a key was locked or had moved on), `Applied`, or `Unfinished`: committed, with some
writes still to be made by recovery. Don't run an `Unfinished` batch again.

What to know:

- Atomic against other `run_update` calls, **not isolated against plain writes**: a `Collection::put` doesn't see the
  locks. A value overwritten that way is listed in `report.overwrote_unlocked`.
- A crashed transaction leaves locks; only `recover_stale_updates` frees them. Run it at startup and periodically,
  with a `max_age` well above the longest pause a live process can have.
- A committed value that can never be stored is kept under `.conf/txn-update-aborted/` for a person to resolve.

## Stores without conditional deletes

On R2 or MinIO, undoing a `txn::run` reads each key again and then deletes it. What is written there in between, for
instance by a retry of the same batch, is deleted instead.

## One native transaction (`redb`)

`Backend::as_atomic()` returns the capability when the backend has it. `put_with_index` writes an entry and its index
pointer together; `AtomicBackend::commit_batch` takes `BatchOp::put` / `BatchOp::delete` on raw keys with sealed
bodies.

```rust
use s3db::{PointerPut, RowPut, put_with_index};

if let Some(atomic) = backend.as_atomic() {
    let outcome = put_with_index(
        atomic,
        &cipher,
        RowPut::new(&NOTES, "t3", &note, None),
        PointerPut::new(&by_title, "third", &"t3".to_string(), None),
    )
    .await?;
}
```
