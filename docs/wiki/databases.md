# Databases

[Wiki index](README.md)

`s3db::db` is the engine that will take the place of the current one: tables of rows over one log of commits, which
every process that writes shares. **It is under construction, and not for real data yet**: see
[what it can't do yet](#what-it-cant-do-yet). Collections, indexes and `lsm` tables don't use it.

What it is for: a commit is stored whole or not at all, also over several tables; an `Ok` means that it is stored for
good; and all of them have one order, the same for everybody, which no clock takes part in.

## Open, write and read

```rust
use s3db::db::{Batch, Database, NewDatabase, Options};
use std::time::Duration;

let new = NewDatabase::new(1_000_000, 100_000);
let database = Database::open_or_create(backend.clone(), cipher.clone(), "app/main", new, Options::default()).await?;

let timeout = Duration::from_secs(10);
database.create_table("users", timeout).await?;      // fine if it exists

let mut batch = Batch::new();
batch.put("users", "ada", "Ada Lovelace").delete("users", "bob");
let version = database.commit(batch, timeout).await?; // stored for good

let snapshot = database.snapshot();                   // what this handle knows, without a request
let row = snapshot.get("users", "ada").await?.expect("it was just written");
assert_eq!(row.version, version);
```

- The database is everything under its root, `app/main` here. Nothing else may write or delete there, bucket lifecycle
  rules included: see [bucket layout](bucket-layout.md#databases-root).
- `open_or_create` creates one if there is none, so a mistyped root gives an empty database. Where one has to be there,
  use `Database::open`, which fails with `NotFound`.
- `NewDatabase` only counts when the database is created. Both numbers are commits, not time.
- `Database` is cheap to clone, and the clones are the same handle. Make commits from several tasks at once rather than
  one after another: they share requests.
- Any number of processes can have it open and write. There is no lease and nobody to wait for if one dies.
- Table names have 1 to 64 characters of `[A-Za-z0-9_-]`, keys 1 to 1024 bytes and values up to 1 MiB. A batch has up
  to 10 000 writes and conditions, and 16 MiB. Over 64 KiB it takes two requests to the store instead of one.

It needs a store whose conditional writes also hold between writes that overlap. The `s3` and `r2` drivers
[check that](configuration-and-backends.md#conditional-writes) before the first one. The `redb` engine of `local` works;
the `files` engine is refused with `ErrorKind::Config`.

## How a commit ends

Stored, not stored, or not known. **After an `Unconfirmed` don't just repeat it**: ask `Database::settle` first. The
table and an example are in [errors](errors.md#commits-of-s3dbdb).

The commits of a handle keep the order they were asked for in, and none overtakes another. One that ends as `Unconfirmed`
may arrive later, but only at the position its `Unknown` names, never after what was written there since.

## Conditions

```rust
use s3db::ErrorKind;

/// Adds one to a counter, whoever else does it at the same time.
async fn count(database: &Database, name: &str, timeout: Duration) -> anyhow::Result<()> {
    loop {
        let row = database.latest().await?.get("counters", name).await?;
        let mut batch = Batch::new();
        let count = match row {
            Some(row) => {
                batch.require_version("counters", name, row.version);
                String::from_utf8(row.value)?.parse::<u64>()?
            }
            None => {
                batch.require_absent("counters", name);
                0
            }
        };
        batch.put("counters", name, (count + 1).to_string());
        match database.commit(batch, timeout).await {
            Err(error) if ErrorKind::of(&error) == ErrorKind::Conflict => {} // somebody else was first
            ended => return ended.map(drop),
        }
    }
}
```

Without a condition the last commit wins. A condition can be on a row that the batch doesn't write. What a batch read
and has no condition on isn't checked.

## What a snapshot shows

A `Snapshot` is the database after one commit: every one up to `Snapshot::lsn`, whole, and none of the later ones. It
never changes, whoever writes meanwhile, and it goes on working while the store is away as long as its rows are in
memory.

| | Has | Requests |
|---|---|---|
| `Database::snapshot()` | what this handle has committed or read | none |
| `Database::latest()` | also every commit that anybody had confirmed before the call | one at least |

A handle doesn't look for the commits of others by itself, but what it shows never goes back. The rows that are replaced
or flushed while a snapshot exists stay in memory for it, so don't keep one for long.

## Maintenance

Nothing runs by itself. What isn't flushed stays in the memory of every process, and opening the database reads all of it
again. Call this now and then, from any process with the database open, and more often the more is written:

```rust
database.flush(Duration::from_secs(60)).await?; // rows go from the log to objects under sst/
database.checkpoint().await?;                   // what opening the database starts from
database.trim().await?;                         // drops the commits that nobody has to read any more
```

- In that order: a checkpoint is worth more right after a flush, and `trim` goes by the last checkpoint.
- None of them stops the commits. Several processes at once are fine, and so is dying or giving up halfway: call them
  again. No row is lost, and there is nothing to repair.
- `trim` leaves an object of some 200 bytes for each commit, for good. It keeps the position taken, so that a write that
  arrives late can't get in. **Don't delete them.**
- A process that was stopped for long finds its commits trimmed and goes on from the checkpoint. What it had sent ends at
  its own position or nowhere.

## What it can't do yet

- Read more than a row by its key: there are no scans, no indexes and no transactions that check what they read.
- Merge or delete the objects of `flush`. They pile up, and reading a row takes longer the more there are.
- Slow down whoever writes faster than somebody flushes.
- Delete a table or a database, [back one up](backup-restore-migration.md#copying-a-database-of-s3dbdb), or
  [rotate its key](encryption-and-key-rotation.md#key-rotation).
- Tell that the last commits were deleted from outside, or that the bucket was put back to an earlier copy.

The format and the protocol are in the [specification](../s3db-commit-log.md), in Spanish.
