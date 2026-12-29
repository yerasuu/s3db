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
- A sweep that comes too early, or whose clock is ahead, loses no data: the `put` uploads its parts again, up to three
  times, and then fails with `ErrorKind::Conflict`. The blob that was there stays whole.
- Parts of a `put` cut off just as it replaced a blob stay until that blob is next written or deleted, and the next
  sweep removes them.
- A blob whose manifest can't be read keeps its parts and is no error: check `is_complete()` of the `SweepReport`,
  and its `unreadable`.
- A blob has no history and no tombstone: `delete` is final. A `Blob::put` that fails is not spooled: call it again.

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

`get_json_uncached` and `object_exists` ask the store itself, past every cache. `Backend::list_page(prefix, after,
limit)` is a portable, stateless cursor (a key, not an opaque token) that `delete_prefix`, `count_prefix` and
everything above build on. The wire format is MessagePack, encrypted unless the cipher is
`EncryptionMode::Disabled`; `.conf/encryption.json` itself is never encrypted.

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

The key is authenticated: open with the same one used to seal. `Backend::get_stream_to` writes into any `AsyncWrite`,
and `Cipher::open_stream_to` / `open_stream_verified` decrypt from a reader into a writer in 4 MiB chunks.
`open_stream_to` can emit data before it discovers damage; only `Ok` means the whole object was good.
`open_stream_verified` checks everything before writing the first byte. On S3 an upload stops at 5 GiB.
