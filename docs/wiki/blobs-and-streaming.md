# Blobs and streaming

[Wiki index](README.md)

One object holds at most 256 KiB (`MAX_OBJECT_BYTES`). Above that there are two options.

## `Blob`

A value split into sealed parts, addressed and compare-and-swapped as one thing. Works on every backend, with no
feature flag. The whole value is held in memory.

```rust
use s3db::{Blob, Cas, MIN_ORPHAN_PART_AGE};

const PAGES: Blob = Blob::new("pages");

assert_eq!(PAGES.put(b, &cipher, "home", &body, None).await?, Cas::Ok);
let (manifest, etag) = PAGES.head(b, &cipher, "home").await?;       // size and write time, no parts read
let (read, _) = PAGES.get(&backend, &cipher, "home").await?;        // takes `&Arc`s
PAGES.put(b, &cipher, "home", b"short", etag.as_deref()).await?;
let report = PAGES.sweep_all_orphan_parts(b, &cipher, MIN_ORPHAN_PART_AGE).await?;
assert!(report.is_complete());
let names = PAGES.list_names(b).await?;
PAGES.delete(b, &cipher, "home").await?;
```

- Default maximum size 64 MiB (`with_max_total_bytes`), part size 256 KiB (`with_part_bytes`).
- A write that dies halfway leaves parts nothing names. **Only `sweep_orphan_parts` / `sweep_all_orphan_parts`
  remove them**; the minimum age may not be below 60 s. Give it more than your slowest upload takes.
  They leave a blob whose manifest is [queued](cache-and-spool.md#write-spool) as it is until that has been delivered.
- A sweep fails with `ErrorKind::Config` if its clock is [more than five minutes ahead of the
  store's](history-ttl-gc.md#a-clock-that-is-ahead). One that comes too early all the same loses no data: the `put`
  uploads its parts again, up to three times, and then fails with `ErrorKind::Conflict`. The blob that was there stays
  whole.
- Parts of a `put` cut off just as it replaced a blob stay until that blob is next written or deleted, and the next
  sweep removes them.
- A blob whose manifest can't be read keeps its parts and is no error: check `is_complete()` of the `SweepReport`,
  and its `unreadable`.
- A blob has no history and no tombstone: `delete` is final. A `Blob::put` that fails is not applied later: call it again.

## Raw objects

For one typed object at a key of your choice (no history, no collection):

```rust
use s3db::{count_prefix, delete_object, delete_object_cas, delete_prefix, get_json, object_exists, put_json};

put_json(b, "raw/one.json", &42u32, None, &cipher).await?;   // (backend, key, value, expected_etag, cipher)
let (n, etag): (u32, _) = get_json(b, "raw/one.json", &cipher).await?; // default and None if absent
let exists = object_exists(b, "raw/one.json").await?;
if let Some(etag) = &etag {
    // Only the version just read. `Cas::Conflict`: changed or deleted since, and left alone.
    let deleted = delete_object_cas(b, "raw/one.json", etag).await?;
}
delete_object(b, "raw/one.json").await?.ensure_complete()?;

let usage = count_prefix(b, "pages/").await?;                // usage.objects, usage.bytes
delete_prefix(b, "pages/").await?;                           // returns a SweepReport
```

`delete_object` deletes whatever is there; `delete_object_cas` only the version you read, on every built-in driver. On
R2 and MinIO it leaves a small object that reads and listings take for none, see
[conditional deletes](configuration-and-backends.md#conditional-deletes).

`delete_prefix` refuses a prefix with a database of `s3db::db` under it, or what is left of one (`ErrorKind::Refused`),
before deleting anything. It takes an encrypted object `<something>/FORMAT` for one, as it has no key to tell: if it is
an entry of yours, delete it first with `delete_object`, which looks at nothing. On MinIO, a database hidden below
another object is only found, and left whole, once that object is gone. To delete one, see
[databases](databases.md#delete-a-database).

A complete report means that nothing comes back either: a creation under the prefix that you gave up on, with a timeout
for instance, is waited for. If a runtime was shut down with one on its way, `delete_prefix` fails with
`ErrorKind::Conflict` until it can't land any more, 31 minutes at most, see [the write spool](cache-and-spool.md#write-spool).
What was queued with `enqueue` for keys under the prefix is dropped, by whichever process that shares the spool.

`put_json` takes any key, also one below another object's (`a.json/b.json` next to `a.json`), which MinIO stores and
[leaves out of listings](configuration-and-backends.md#looking-for-hidden-entries). Don't create those.

`get_json_uncached` and `object_exists` ask the store itself, past every cache. `object_exists` lists the key, and only
reads it if it has a `/` and isn't listed, as MinIO may be hiding it.

`Backend::list_page(prefix, after, limit)` is a portable, stateless cursor (a key, not an opaque token) that
`delete_prefix`, `count_prefix` and everything above build on. The wire format is MessagePack, encrypted unless the
cipher is `EncryptionMode::Disabled`; `.conf/encryption.json` itself is never encrypted.

## Streaming

With the `streaming` feature, files go up and down without being held in memory. These are **raw bytes at a raw key**:
no encryption unless you seal them, no compare-and-swap, no history.

```rust
use std::path::Path;

let key = "files/big";
cipher.seal_stream(key, Path::new("plain.bin"), Path::new("sealed.bin")).await?;
backend.put_stream(key, Path::new("sealed.bin")).await?;

backend.get_stream(key, Path::new("fetched.bin")).await?;
cipher.open_stream(key, Path::new("fetched.bin"), Path::new("back.bin")).await?;
backend.delete(key).await?.ensure_complete()?;
```

`seal_stream` and `open_stream` read a regular file only: a pipe, a device or a directory is refused before anything is
written, as neither has a length to tell. `seal_stream` also fails if the file isn't as long as it says, as those of
`/proc`, or changes its length while it is read. A stream that comes through a pipe is opened with `open_stream_to`.

Both replace their destination only once the whole result is there, by way of a `.s3db-download-*` file next to it, as
`get_stream` does below: a call that fails or is dropped leaves what was there. The destination has to be missing or a
regular file, or a link to either, in a directory that takes new files. A pipe, a device, an open descriptor by name
(`/dev/stdout`, `/proc/self/fd/N`) and a file that is a mount point are refused before anything is written, as a call
that fails would leave part of a result there; `open_stream_to` writes into any writer. A process killed during a call
can leave the `.s3db-download-*` file, after `open_stream` with plaintext in it. What the list below says of a replaced
file holds here too.

No call writes over the file it reads, whatever leads there: the same path, a symlink, a hard link or a descriptor by
name. `seal_stream` and `open_stream` refuse a destination that is their source, and `get_stream` of the `local` driver
anything inside its bucket (see below), with `ErrorKind::InvalidInput`. The calls that take a reader and a writer, such
as `open_stream_to` and `reseal_stream`, can't tell: don't give them both ends of one file.

What the library keeps data in is its own. `get_stream` of any backend, through any wrapper, refuses a destination
there with `ErrorKind::InvalidInput`, and so do `Cipher::seal_stream` and `open_stream` (their error holds an
`std::io::Error` of kind `InvalidInput`), of the same `s3db-crypto` as `s3db` uses. `open_stream_to` and
`reseal_stream` write to a writer that you opened, and can't tell:

| Directory | Refused | From |
|---|---|---|
| Bucket of a `local` backend: objects, version counters, locks, the database | all below it | the backend is made |
| Spool: writes not sent yet | all below it | the `SpooledBackend` is made |
| `disk` or `redb` cache `dir` | all below it | the `CachedBackend` or `TypedCache` is made |
| LSM log: `wal_path` and what goes with it | that name and `<name>.*` in its directory, nothing else there | `Table::open`, `read_log`, `salvage_log` |

The list is one for the whole process and is never shortened: what a store leaves behind it is data too. Every name that leads there is refused: `..`, a
symlink, a bind mount of the directory or of one in it, what is mounted inside it, an open descriptor, and a path through
the directory to a link that leads out. A destination that is written in place (by descriptor, or a file that is a mount
point) is also refused if it has more than one hard link, as one may be in there. If one of the directories can't be
looked at, every download is refused.

What isn't protected:

- The directories of other processes, and those this process hasn't opened yet. Keep downloads away from them.
- A directory that a symlink in one of those leads to, when the destination is named by its own path and not through it.
  The `files` engine follows no link inside its bucket, so nothing of a bucket is found that way.

`put_stream` takes a regular file too, and anything else is `ErrorKind::InvalidInput`. A file that isn't as long as it
says, or changes its length while it is uploaded, is `ErrorKind::Conflict` and isn't stored: what was at the key stays.
Only the length is watched, so don't write over the file while it is uploaded.

The key is authenticated: open with the same one used to seal. `Backend::get_stream_to` writes into any `AsyncWrite`,
and `Cipher::open_stream_to` / `open_stream_verified` decrypt from a reader into a writer in 4 MiB chunks.
`open_stream_to` can emit data before it discovers damage; only `Ok` means the whole object was good.
`open_stream_verified` checks everything before writing the first byte. On S3 an upload stops at 5 GiB.

`get_stream` writes to a `.s3db-download-*` file next to the destination and renames it over the destination once it is
whole, so a call that fails or is dropped leaves the destination alone. What follows from that, with the drivers of
this crate:

- The destination's directory has to accept new files, be readable, and have room for the object while the old file is
  there.
- The new file is synced before the rename and the directory after it, so a power cut leaves the old file or the whole
  new one. A sync that fails is an error and leaves the old file; only if the last one fails, that of the directory, is
  the new file there all the same, and the error says so. A file system that can't sync a directory, such as an SMB
  share, is refused with nothing written (`ErrorKind::Config`). The same goes for `seal_stream` and `open_stream`.
- A replaced file keeps its owner and group only as far as the process may set them (`root` can, another user
  only the group, and only to one of its own). It loses its hard links, whose other names keep the old content, its ACLs
  and its other extended attributes.
- A process killed during a download leaves its `.s3db-download-*` file, with part or all of the object in it. s3db
  never removes one, as it can't tell it from the file of a download still running, in another process or on another
  machine that shares the directory. Delete them when nothing is downloading there.
- A handle already open on the old file keeps the old content: open the destination again to read the new one.
- A destination that can't be replaced is written to as the bytes come: a pipe or a device, an open descriptor by name
  (`/dev/stdout`, `/dev/fd/N`, `/proc/self/fd/N`), also when it is a regular file, and on Linux a file that is itself a
  mount point, as containers mount single files. There a call that fails leaves part of the object, and one that is
  dropped may still truncate the destination or write to it afterwards.
