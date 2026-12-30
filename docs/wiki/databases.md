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

let new = NewDatabase::new(1_000_000);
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
- `NewDatabase` only counts when the database is created. Its numbers are commits, not time. The one of `new` is how many commits an idempotency key is remembered for, at most some 100 bytes of memory and of each checkpoint for each.
  The one of `with_retention`, 1000 if not set, is for how many, at least, replaced data is kept for the reads still using
  it. Flushes and new tables don't count. A busy database, whose commits share requests, keeps it for more.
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

`latest` and `Database::open` end also while others go on writing, however fast: what is committed meanwhile may be in
them or not.

A handle doesn't look for the commits of others by itself, but what it shows never goes back. The rows that are replaced
or flushed while a snapshot exists stay in memory for it, so don't keep one for long.

Rows that were flushed, or are of a batch over 64 KiB, are read from the store. A handle keeps in memory the blocks of
them that it read last, up to 32 MiB, and doesn't ask for those again. Each handle has its own, so lower the limit if a
process opens many databases, and raise it if it reads much of one:

```rust
let options = Options::default().with_max_block_cache_bytes(256 * 1024 * 1024); // 0 keeps nothing
```

The limit includes what tells which rows each object has, some 2 bytes for each row and a few hundred for each 64 KiB.
Without room for that of all the objects that you read, each read asks for it again.

## Maintenance

Nothing runs by itself. What isn't flushed stays in the memory of every process, opening the database reads all of it
again, and [at some point commits wait for it](#when-nobody-flushes). Call this now and then, from any process with the database open, and more often the more is written:

```rust
database.flush(Duration::from_secs(60)).await?; // rows go from the log to objects under sst/
database.checkpoint().await?;                   // what opening the database starts from
database.trim().await?;                         // drops the commits that nobody has to read any more
```

- In that order: a checkpoint is worth more right after a flush, and `trim` goes by the checkpoints.
- `flush` returns `false` if there was nothing to do. It also takes care of commits without rows, such as those that
  create a table, which `trim` can only drop after it.
- **The last two checkpoints are kept, and `trim` only drops what the older one of them covers.** If one is damaged or
  lost, the database still opens from the other one and the log, with every row, and a warning is logged. So the commits
  of a flush are dropped the next time around: the first `trim` of a database drops nothing.
- One `trim` deletes at most some 1000 old checkpoints. After a long time without any, call it again for the rest.
- A damaged checkpoint doesn't count as one of the two, and goes away once there are two later ones. `s3db-inspect verify`
  tells of it, and also of a trimmed database that has one left alone. Calling `checkpoint` is
  enough to have two again: it stores a damaged one of the last commit again, and if it is the older one that is damaged or
  lost, it adds a commit without changes to have a position for another one.
- None of them stops the commits. Several processes at once are fine, and so is dying or giving up halfway: call them
  again. No row is lost, and there is nothing to repair.
- `trim` fails with `Corrupt`, and drops nothing, while an object under `sst/` that the database needs is missing or
  damaged: the log may be the last thing that has its rows. The error names the object. Restore it from a backup, or from
  an old version if the bucket keeps them, and call `trim` again.
- To know, `trim` downloads each object that `flush` stored once, before it drops the commits with the same rows. It takes
  16 MiB of memory or little more, however large they are. `s3db-inspect verify <root>/` reports a missing one at any time.
- **Check that no lifecycle rule of the bucket expires objects under the root.** Once the log is trimmed, the objects under
  `sst/` are the only ones with the rows, however old they are. A rule for the whole bucket, or for a prefix above the
  root, counts too. `s3db` can't see the rules, so nothing warns of them before an object is gone. One that only aborts
  incomplete multipart uploads, or that expires noncurrent versions, is fine.
- `trim` leaves an object of some 200 bytes for each commit, for good. It keeps the position taken, so that a write that
  arrives late can't get in. **Don't delete them** other than [with the whole database](#delete-a-database).
- A process that was stopped for long finds its commits trimmed and goes on from the checkpoint. What it had sent ends at
  its own position or nowhere.

### When nobody flushes

**Commits stop once the rows that aren't flushed take up 256 MiB of memory.** They wait for a flush, of any process, and
fail with `ErrorKind::Overloaded` if there is none within their timeout: nothing of them is stored, so they can be
repeated. Otherwise whoever writes faster than somebody flushes would end up with the memory of every process that has the
database open. Reads, `flush`, `create_table` and `settle` go on.

```rust
let options = Options::default().with_max_unflushed_bytes(1024 * 1024 * 1024); // 16 MiB at least
```

- Each row counts as its key, its value and some 230 bytes, so 256 MiB are some million small rows. A batch over 64 KiB
  counts as little more than 1 MiB whatever its size, so they are some 250 of those.
- Flush well before that, by time or by how much is written: a commit that waits for a flush of another process may take
  some 3 seconds more to find out.
- The rows that a `Snapshot` still needs count too. If commits go on failing after a flush, look for one that is kept.
- **Give every process the same limit.** A handle always reads what the others wrote, also over its own limit, and then
  can't commit until that is flushed. The memory of one that only reads is bounded by the limit of those who write.

## Delete a database

`Database::destroy` deletes a database with all that it has, for good. Nothing else does: `delete_prefix`,
`MultiIndex::clear` and `s3db-inspect rm` refuse its objects.

```rust
use s3db::db::{Database, DatabaseId};

let id: DatabaseId = "00112233445566778899aabbccddeeff".parse()?; // as `Database::id` said when it was created
Database::destroy(backend, cipher, "app/main", id).await?;
```

- **The id is the confirmation.** Keep it, or have whoever decides type it. Reading it right before with
  `Database::id_at` confirms nothing.
- If it fails or the process dies, call it again with the same id. Meanwhile the database is as it was, or can't be
  opened. It never opens empty or with fewer rows.
- It leaves what keeps every process from writing to it again. `Database::destroy_leaving_nothing` is a call of its own:

| | `destroy` | `destroy_leaving_nothing` |
|---|---|---|
| Stays in the bucket | some 200 bytes for each commit there was, without any data | nothing (on R2 and MinIO, 20 bytes at `FORMAT`) |
| A process that still has the database open | every commit fails with `Refused` | **may get an `Ok` for a commit that is lost** |
| A new database at the same root | never | yes, once the call has ended |

**Use `destroy_leaving_nothing` only if you are sure that every process has closed the database**, and don't create
another one there until it has ended. Nothing can check that: one that was left open and is behind can also damage a new
database at that root. It can be called after `destroy` too, and deletes the rest.

- Commits that others make meanwhile are stored before the end and destroyed with the rest, or fail with `Refused`.
- A damaged database can be destroyed too. If a record of its log can't be read, `destroy` ends as `Corrupt`, with the
  database closed for good, and only `destroy_leaving_nothing` goes on. Records that are missing don't matter.
- If `<root>/FORMAT` is missing, the log tells which database it was. All that is left of it has to be readable and of the
  same id, or both `Database::id_at` and `destroy` end as `Corrupt` and change nothing. With nothing left of the log
  either, the objects under `<root>/ckpt/` and `sst/` tell, as those that a process stores just after its database was
  deleted: then each of them has to be readable and of the same id. The error names the one that isn't. Look at it, and
  delete it with the tools of the store if it can go.
- Old versions stay in a bucket that keeps them.
- From a terminal, `s3db-inspect destroy-database`: see [command line tools](command-line-tools.md).

## Make another one out of a copy

A copy made with the tools of the store is the same database as its original, and only opens at the same root.
`Database::adopt` makes a new one out of it, at another root and with another id: see
[the backup guide](backup-restore-migration.md#a-database-of-its-own-out-of-a-copy).

## What it can't do yet

- Read more than a row by its key: there are no scans, no indexes and no transactions that check what they read.
- Merge or delete the objects of `flush`. They pile up, and reading a row takes longer the more there are.
- Delete a table, [back a database up](backup-restore-migration.md#copying-a-database-of-s3dbdb), or
  [rotate its key](encryption-and-key-rotation.md#key-rotation).
- Tell that the last commits were deleted from outside, or that the bucket was put back to an earlier copy.

The format and the protocol are in the [specification](../s3db-commit-log.md), in Spanish.
