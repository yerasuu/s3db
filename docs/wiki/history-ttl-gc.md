# History, expiry and garbage collection

[Wiki index](README.md)

## History

`Collection::put`, `update`, `put_with_index` and the ops of `Collection::put_op` archive the value they replace under
`<prefix>/.history/<name>/`, keyed by the etag it had. That costs two extra reads and two extra writes per overwrite,
and one extra write per creation. `without_history()` turns it off. Other [transactions](transactions.md#history), `Singleton`, `Blob` and
[LSM tables](lsm-tables.md) keep none.

```rust
for version in NOTES.list_versions(b, "h").await? {
    let value: Option<Note> = NOTES.get_version(b, &cipher, "h", &version).await?;
    let at_ms = NOTES.version_timestamp(b, &cipher, "h", &version).await?;
}
let created: Option<u64> = NOTES.created_at(b, &cipher, "h").await?;
```

There is no rollback call: `get_version`, then `put`.

While the store can't be reached, an overwrite fails before it is sent (there is nothing to archive).

## Soft delete

```rust
let state: PurgeState = NOTES.delete(b, &cipher, "h").await?;
for (name, tombstone) in NOTES.list_tombstones(b, &cipher).await? {
    println!("{name} deleted at {}", tombstone.deleted_at_ms);
}
NOTES.restore::<Note>(b, &cipher, "h").await?;
```

`restore` undoes the last delete and fails if the name has been created again with another value. It works until the
tombstone is purged (`GcConfig::tombstone_purge_age`).

`list_tombstones` returns them all at once, so it fails with `ErrorKind::Refused` if they take more than
[`max_list_bytes`](configuration-and-backends.md#s3-parameters). A sweep reads those of one name at a time and has no
limit on how many names there are, but it deletes nothing of a name whose tombstones alone take more than that, which
only objects stored by somebody else can bring about, and returns the error.

**A delete is not erasure.** Archived versions stay, also after `delete_without_archive` or a hard expiry. To remove
them: `list_deleted_names`, `forget_deleted_history` (all deleted entries), `forget_history_version` (one version),
`forget_tombstone`. `list_deleted_names` never gives an entry that is there. To be sure on stores that
[leave some out of listings](configuration-and-backends.md#looking-for-hidden-entries), it makes two more requests for
each name it gives, and fails if one gets no answer.

An entry that is [queued](cache-and-spool.md#write-spool) to be created isn't a deleted one for `forget_deleted_history`:
its versions stay, with a warning in the log. Delete it, or call `recover_pending`, and call that again.

`forget_history_version` can leave the small record of when the version was archived, which holds nothing of the value,
if the store fails or somebody writes it again meanwhile. It logs a warning for each one left (target
`s3db::collection`), and calling it again removes it. On R2 and MinIO each version forgotten leaves
[a marker](configuration-and-backends.md#conditional-deletes) of 20 bytes, whose key has the name of the entry.

## Point-in-time reads

```rust
use s3db::{ReadSnapshot, Update};

let snapshot = ReadSnapshot::open(b, &cipher, Duration::from_secs(60)).await?;
NOTES
    .update(b, &cipher, "h", |n: &mut Note| {
        n.text = "v2".into();
        Ok(Update::Write)
    })
    .await?;
let old: Option<Note> = snapshot.get(b, &cipher, &NOTES, "h").await?; // the value before the update
snapshot.close(b).await?;
```

This is per entry, not a consistent view across entries. It sees only what history recorded; after a transaction with ops from
anywhere but `Collection::put_op`, or
in a collection `without_history`, it returns the newer value. The same goes for what
[`enqueue`](cache-and-spool.md#write-spool) delivers after the snapshot was opened: it gives an entry created that way,
or its newer value. Past `max_duration` reads fail. The snapshot's lease
keeps GC from pruning the versions it needs.

## Expiry (TTL)

```rust
use s3db::{ExpiryConfig, ttl};
use std::time::{Duration, SystemTime};

ttl::set_ttl(b, &cipher, &NOTES, "h", Duration::from_secs(3600)).await?;
let deadline: Option<SystemTime> = ttl::expiry_of(b, &cipher, &NOTES, "h").await?;
ttl::clear_expiry(b, &cipher, &NOTES, "h").await?;
ttl::set_expiry(b, &cipher, &NOTES, "h", SystemTime::now()).await?;

let report = ttl::expire_due(b, &cipher, &NOTES, SystemTime::now(), &ExpiryConfig::default()).await?;
```

- **Nothing expires until `expire_due` (or `MaintenanceScanner`) runs.** `get` doesn't check deadlines; call
  `expiry_of` if you need the exact instant.
- `ExpiryConfig { soft }` is `true` by default: expiry behaves like `delete` and can be restored.
  `ExpiryConfig::default().with_soft(false)` removes entries for good (their older history stays).
- **A deadline belongs to the name**, not to the value: deleting or recreating an entry doesn't clear it.
- Failures are in `report.failures`, not in the `Result`.
- Expired entries take space until `GcConfig::history_max_age` prunes them, unless `soft` is `false`.
- On an endpoint without conditional deletes (R2, MinIO), a name whose deadline was cancelled or carried out keeps a
  small object under `.expiry-at/`, until it is given a deadline again. On any endpoint, a name keeps one from then on
  if a process died while setting or cancelling its deadline and a sweep had to clean up after it, or if
  `clear_expiry` was called while an earlier call for the name, given up or without an answer, could still land.
- `clear_expiry` works at once in that last case too, and nothing expires after its `Ok`.
- `set_expiry`, `clear_expiry` or a restore can fail with "an expiry sweep may be deleting this entry".
  `compat apply --steps move-times` died halfway, and the original record of the deadline is damaged, so nothing tells
  whether a sweep had begun to delete the entry. Trying again doesn't help, and `expire_due` reports the entry in
  `failures` each time. To keep the entry, read it and `put` it again with the same value, after the error; otherwise
  `delete` it. Then repeat the call, which replaces the damaged record. Don't delete the record: that cancels the
  deadline while a delete may still be on its way. If the error says that the sweep is of a newer version, change the
  deadline with that version: this one doesn't touch what it can't understand. If the copy that `move-times` made is
  what is damaged, a restore replaces it and stops any sweep of that entry, unless the original is of a newer version.

## Garbage collection

```rust
use s3db::{GcConfig, gc};

let config = GcConfig::default().with_history_max_age(Some(Duration::from_secs(90 * 24 * 3600)));
let report = gc::sweep(b, &cipher, &NOTES, &config).await?;
assert!(report.is_complete());
```

`sweep` retries pending deletes, removes old tombstones, prunes history past `history_max_age`, and deletes expired
snapshot leases. What it couldn't read or finish is no error: check `is_complete()` of each report, and
`GcReport::unreadable`.

| `GcConfig` field | Default |
|---|---|
| `tombstone_retry_age` | 60 s |
| `tombstone_purge_age` | 30 days |
| `history_max_age` | `None`: history is never pruned |
| `unreadable_lease_max_age` | 24 h |

If you also queue writes with [`enqueue`](cache-and-spool.md#write-spool), keep `history_max_age` longer than writes can stay queued.

## A wrong clock

Ages and deadlines are shared by every machine that uses the bucket. With the `s3` and `r2` drivers s3db compares the
machine's clock with the store's, which comes in the `Date` of every answer. **If they are more than five minutes apart it
goes by the store's**, for all it writes and compares: history, tombstones, `set_ttl`, expiry, snapshots, writer leases,
transactions, backups and the ages of every sweep. The log has one warning (target `s3db::clock`) that says by how much
the machine is off. Set its clock all the same: s3db doesn't touch the clock of the system, and the rest of your application uses
it.

- **The date given to `set_expiry` is a time of this machine's clock**, as one made of `SystemTime::now()` is, and is moved
  by as much as that is wrong: an hour from now is an hour. So is a date that comes from elsewhere, which nothing tells
  apart. `expiry_of` gives the deadline by this machine's clock again, to be compared with `SystemTime::now()`.
- The `now` given to `expire_due` is taken back by as much as the machine is ahead, whatever it is. It is never moved
  forward: with a clock that is behind, entries expire later. `MaintenanceScanner` goes by the store in both cases.
- The time is learned from the requests there are anyway. If s3db needs it before the first of them, it makes one `GET` of
  `.conf/clock`, an object that is never there, or two if the first doesn't settle it. If the machine's clock is set
  meanwhile, or the machine was suspended, it learns it again.
- The times that a corrected machine writes are right to about a second, and a snapshot or a history that spans several
  machines is no more exact than that.
- Up to five minutes nothing is corrected: keep every machine's clock in time (NTP).
- With a `local` engine there is no other clock to compare with, and a [backend of your
  own](configuration-and-backends.md#writing-your-own-backend) can't say its time: the machine's clock is trusted. The
  ages of the files in the [spool](cache-and-spool.md#write-spool) go by the machine's too, which is the one that dates them.
- 0.8.x writes the time of its machine. Until every one is updated, what one with a wrong clock writes is still wrong,
  and so is what was written before.

### Which answers count

A proxy on the way may have a clock of its own. So a `Date` only counts if:

- the answer is a success, a `404` or a `412`, doesn't come from a cache (`Age`), and took less than a minute;
- it is between 2026 and 2100;
- it is within five minutes of the time that the request was signed with. S3, R2 and MinIO refuse a signature that is a
  quarter of an hour off, so there the store has confirmed it. The SDK signs with the last `Date` it saw, so with a store that
  takes any signature it takes two answers in a row that agree. **A proxy that always gives the same wrong time to such a
  store can't be told from it.**

When in doubt, less is deleted:

- If answers that count contradict each other, as those of several servers with a clock each, sweeps go by the earlier time
  and what is written gets the later one, for an hour since the last contradiction.
- If none counts, sweeps delete nothing for its age, with one warning in the log, and what is written has the machine's
  time. Transactions that nobody finishes and leases of writers that are gone go by the machine's as well, or they would
  block their keys for good.

## Maintenance

One call for both passes over every collection you register:

```rust
use s3db::{ExpiryConfig, MaintenanceScanner};

let scanner = MaintenanceScanner::new(config).with_expiry_config(ExpiryConfig::default());
for report in scanner.run(b, &cipher, &[&NOTES]).await? {
    assert!(report.is_complete());
}
```

Call it from your own timer. It doesn't run migrations, key rotation, LSM maintenance, transaction recovery, blob
orphan sweeps or spool delivery.
