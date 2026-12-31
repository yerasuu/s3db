# LSM tables

[Wiki index](README.md)

`lsm::Table` stores many small rows: a local write-ahead log, an in-memory table, immutable encrypted SSTables in the
bucket, and compaction. A flush of thousands of rows is one upload. Keys and values are bytes (or typed rows).

The rules that differ from collections:

- **One writer per table.** Whoever opens it to write shuts out the writer before.
- **You choose what the `Ok` of a write means** when you open the table: that it is on the local disk, or that it is in
  the bucket. See [Where a write is acknowledged](#where-a-write-is-acknowledged).
- Rows are visible to other processes once they are flushed, never before.
- No history, no TTL, not part of backups.

## Write and read

```rust
use s3db::lsm::{Acknowledge, Table, TableConfig, WriterAccess, WriterLease, maintenance};
use s3db::LsmMaintenanceConfig;
use std::time::Duration;

let config = TableConfig::new(backend.clone(), cipher.clone(), "tables/events", "data/events.wal".into());
let lease = WriterLease::acquire(backend.as_ref(), &cipher, "tables/events", "host-1", Duration::from_secs(60)).await?;
let table = Table::open(config, WriterAccess::Leased(lease), Acknowledge::InLocalLog).await?;

table.put(b"k1".to_vec(), b"v1".to_vec()).await?;
table.delete(b"k2".to_vec()).await?;
let value = table.get(b"k1").await?;
let rows = table.scan(Some(b"k"), None).await?;   // start <= key < end

table.renew_lease().await?;                       // on a timer, well within the TTL
maintenance::tick(&table, &LsmMaintenanceConfig::default()).await?; // flush and compact when due
table.flush().await?;
table.release_lease().await;
```

- `WriterAccess::Leased` takes a lease in the bucket, which keeps a second writer out across machines. Give each
  process its own holder id. Expiry goes by [the clock of the store](history-ttl-gc.md#a-wrong-clock) if the machine's is
  wrong. Where the store has none, a wrong one can let a second writer in early.
- `WriterAccess::SingleProcess` is for a table no other process ever writes, and needs no renewal. Opening with it
  fails while the table has a live lease, or one that can't be read. It doesn't keep a later writer out.
- Every other process reads through `Table::open_read_only`.
- Clocks never decide which row is newer. Opening a table stores its writer in the manifest, with a conditional write,
  and from then on the store accepts no flush or compaction of an earlier one. That writer keeps acknowledging rows
  into its own log until its next `flush`, `compact` or `renew_lease`, which fails with `ErrorKind::Conflict`. The rows
  it had not flushed are not in the table: get them with `Table::read_log` (see [The local log](#the-local-log)).
- Keys are at most 4 KiB and ordered as bytes. Defaults: flush threshold 4 MiB (`with_flush_threshold_bytes`), at most
  64 MiB of rows that aren't flushed ([see below](#rows-that-arent-flushed)); a table is due for compaction at 4
  SSTables.
- `TableConfig::new` takes a `Cipher` by value (clone it).
- One scan is one point in time, whatever is written or flushed meanwhile. Two calls are two moments, and so are a
  table and its secondary index.

Readers in other processes:

```rust
let reader = Table::open_read_only(TableConfig::new(
    backend.clone(),
    cipher.clone(),
    "tables/events",
    "data/unused.wal".into(), // never created
))
.await?;
let value = reader.get(b"k1").await?;
```

## Where a write is acknowledged

`Table::open` and `SecondaryLsmIndex::open` ask for an `Acknowledge`. It applies to `put`, `put_typed` and `delete`,
isn't stored, and can be another one the next time.

**`Acknowledge::InLocalLog`**: `Ok` means that the write is in the log on this machine's disk. It makes no request
unless [there is no room](#rows-that-arent-flushed) for more rows.
**Losing the machine or its disk loses every row not flushed yet**, though its write returned `Ok`. For rows you can
produce again, or can afford to lose since the last flush.

**`Acknowledge::InBucket`**: `Ok` means that the write is in the bucket and every reader sees it. What it asks of you:

- **Write concurrently.** Writes under way at the same time share one flush. A flush is three or four requests one
  after another, so a caller that waits for each write gets two or three per second at 100 ms per request. R2 also
  limits the writes to one key to about one per second, and each flush writes the manifest.
- **Run `maintenance::tick` all the time.** Each flush adds an SSTable to the manifest, one object of at most 256 KiB:
  room for some 1,600 with short keys, about fifteen with 4 KiB ones. Compaction is due every four and **rewrites the
  whole table**, so this doesn't suit a large table with a steady trickle of writes. Compactions and writes don't stop
  each other.
- **Handle a full manifest.** Every write then fails, saying so, until a compaction makes room. `tick` compacts and
  publishes what those writes left.
- **Look at the kind of an error**, because the write may have been kept:

  | `ErrorKind::of(&error)` | The write |
  |---|---|
  | `Unconfirmed` | May be in the bucket already, or get there later: it is in the local log, this handle reads it, and
  the next write, `flush` or `tick` that works publishes it. Writing it again is safe if nobody has written that key
  since |
  | Any other | Won't be published. Refused before it was logged, or (`Conflict`) another writer has the table and it
  is only in this one's log, for `Table::read_log` |

- A write dropped halfway, by a timeout say, is like an `Unconfirmed` one.
- A flush left halfway in a runtime that nobody drives any more keeps nobody out: the next one takes its rows along. If
  somebody goes on with the first one later, it publishes nothing and fails with `Unconfirmed`.
- A handle reads its own writes from the moment they are logged, before they are published.

With `InLocalLog` you can still make sure of a batch: once a `flush` called after the writes returns `Ok` (`Ok(None)`
too: an earlier one had taken them), they are in the bucket.

## Maintenance

`maintenance::tick` runs what is due. `LsmMaintenanceConfig` has `flush` (true), `compact` (true) and
`flush_even_if_small` (false; turn it on so readers aren't left behind a quiet table). `flush`, `compact`,
`should_flush` and `should_compact` can also be called directly. With `Acknowledge::InBucket` a flush is due as soon as
there is anything to publish.

### Rows that aren't flushed

They are held in memory, and `flush_threshold_bytes` only says when a flush is due. What bounds them is
`TableConfig::max_unflushed_bytes` (`with_max_unflushed_bytes`): 64 MiB if not set, or four times the threshold if that
is more. It counts keys, values, about a hundred bytes for each row, and the rows that a flush is publishing.

- A write that finds that much taken first flushes, or waits for the flush under way. So writes that are faster than the
  flushes slow down to their pace, and a table that nobody flushes flushes by itself.
- If that flush fails, so does the write, with `ErrorKind::Overloaded`: it is neither in the log nor in the table. Try
  again later. The rows acknowledged before stay where they were. If the manifest is full, only a compaction helps:
  `maintenance::tick` does it.
- Deleting a row that isn't flushed always works.
- Rows can go beyond the limit by one, however large, and a log with more of them still opens.

The local log has the same limit, times four: 256 MiB on disk if nothing is set. It holds every write since the last
flush, so **a table that changes the same rows all the time** fills it with hardly any rows in memory. A flush is due
once the log takes `max_unflushed_bytes`, and at four times that a write flushes, waits or fails as above. The message
says which of the two is full. Without rows written over, the memory always runs out first. While a flush that failed is
tried again, the log may take up to twice as much for a moment.

Raise it for a table that has to go on taking writes for long while the bucket can't be reached.

## Typed tables

A schema, fixed for the table's life, stores columns with per-block min/max that predicates use to skip blocks.

```rust
use s3db::{ColumnDef, Predicate, Schema, Value, ValueKind};

let schema = Schema::new(vec![
    ColumnDef::new("status", ValueKind::Text),
    ColumnDef::new("size", ValueKind::Int64),
]);
let config = TableConfig::new(backend.clone(), cipher.clone(), "tables/jobs", "data/jobs.wal".into())
    .with_schema(schema);
let jobs = Table::open(config, WriterAccess::SingleProcess, Acknowledge::InLocalLog).await?;
jobs.put_typed(b"j1".to_vec(), vec![Value::Text("done".into()), Value::Int64(10)]).await?;
jobs.flush().await?;
let row = jobs.get_typed(b"j1").await?;
let big = jobs.scan_typed_where(None, None, &[Predicate::Gt(1, Value::Int64(5))]).await?; // column by position
```

Kinds: `Int64`, `Float64`, `Text`, `Bytes`, `Timestamp`, `Bool`, `Array`, `Json`. There are no nulls.

## Secondary index

A second table mapping a field to primary keys. It is not kept in sync for you: pair every write. It needs its own
root, log, writer access and `Acknowledge`. Even with `InBucket` in both, a crash between the two writes leaves one
without the other: write both again.

```rust
use s3db::SecondaryLsmIndex;

let config = TableConfig::new(backend.clone(), cipher.clone(), "tables/jobs-by-status", "data/jobs-idx.wal".into());
let by_status = SecondaryLsmIndex::open(config, WriterAccess::SingleProcess, Acknowledge::InLocalLog).await?;
by_status.put(b"done", b"j1").await?;
let keys = by_status.lookup(b"done").await?;
by_status.table().flush().await?;
```

`scan(start, end)` ranges over the secondary field.

## The local log

Flush before handing a table over to another machine. A log left with unflushed rows is refused at `Table::open` once
another writer has opened the table, because replaying it would put those rows over newer ones; move the file away to
open the table without them.

`Table::read_log(&config)` returns those rows without changing the log, once no handle has it open. Nothing says
whether they are newer than the table's, so compare before writing them again:

```rust
let log = Table::read_log(&old_config).await?;
if log.missing_records > 0 {
    // The file lost that many acknowledged writes at its end: these rows may be out of date.
}
// `log.unreadable_bytes` alone is a write that a crash interrupted, which nobody was told had landed.
let mut conflicts = Vec::new();
for (key, value) in log.rows {
    match (table.get(&key).await?, value) {
        (None, MemValue::Put(bytes)) => table.put(key, bytes).await?,
        (None, _) => {} // deleted, and the table doesn't have it
        // An older value that this one replaces, or one written since: yours to decide.
        (Some(current), value) => conflicts.push((key, current, value)),
    }
}
table.flush().await?;
```

A key the table doesn't have may also have been deleted since. The library never removes a refused log: delete
`wal_path` and `<wal_path>.rotating`, if there is one, when you no longer need them. Read it before `forget_key` drops
the key it was written under. A log damaged before its end is an `ErrorKind::Corrupt` and returns nothing.
`Table::salvage_log(&config)` is for that one: it returns the rows around the damage, and in `gaps` every place where
something is missing, with how many acknowledged writes were there if the log says. Any of its rows may be older than
one lost in a gap, so none should go back into the table unchecked. A log that has only lost acknowledged records at
its end can also be opened as it is, with `TableConfig::accept_lost_records` (`accepting_lost_records()`, off by
default): for a disk that confirms writes it doesn't keep.

The log counts its records, so `Table::open` refuses one that lost acknowledged writes, wherever it was cut. Not
noticed: the loss of only the last write when the power also went right after it, a log emptied, deleted or cut within
its first bytes, and an older copy of the whole file. A log begun by v0.7.x or older has no count until the next flush.

Reading a log takes the memory of the rows left in it and of its largest record, however long the log is, damaged or
not: searching past damage reads whole only what starts like a record. Only a flush
makes those rows fewer: with `InLocalLog`, see to it that somebody flushes when `Table::should_flush` says so. The log
keeps every version of a row that is written again and again until then, so on disk it can be much longer than that.

The WAL takes one writable handle at a time: a second `Table::open` on the same `wal_path`, in this process or another,
fails until the first is dropped. The lock is an advisory one on a `<wal_path>.lock` file, which is left in place on
purpose; do not delete it while the table is open. On a filesystem without file locks the table opens anyway, with a
warning and without this check.

An `open`, `read_log` or `salvage_log` left halfway in a runtime that nobody drives any more, or whose future isn't polled,
doesn't keep the log: the next one in the same process takes over within about a second, and the one that was left fails
with `ErrorKind::Conflict` if somebody goes on with it. Another process has no way to tell, and is refused until the
process that has it drops the call or ends.

Before [forgetting an encryption key](encryption-and-key-rotation.md#key-rotation), flush every table.

`BackendRegistry` and `TableLocation` route tables to different backends; see the `lsm` rustdoc.
