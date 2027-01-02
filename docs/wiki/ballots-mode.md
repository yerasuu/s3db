# Servers without atomic conditions: ballots (experimental)

[Wiki index](README.md)

> **This mode is experimental.** A confirmed write is lost without a sign if a listing of the server ever lacks
> something stored or deleted before the listing was asked for. Don't keep the only copy of anything in such a bucket.
> Its bucket layout may change in any release.

s3db normally keeps writers apart with [conditional writes](configuration-and-backends.md#conditional-writes). Some
servers, MEGA S4 among them, [were measured](../measurements-s3.md) to accept all the conditional writes that arrive at
the same moment, so the `s3` driver refuses to write to them. With `experimental_arbitration` it decides who wins with
plain writes and listings instead. How that works: [design](../s3db-slot-arbitration.md) (in Spanish).

## When to use it

Use it if all of this holds:

- You have to use such a server.
- You have another copy of the data, or can afford to lose some of it.
- One or two processes write a given key at a time, and your write rate is low (see [what it costs](#what-it-costs)).

Don't use it with AWS S3, R2, MinIO or any server that honours conditions: it costs more and promises less. Don't use
it for keys that many processes write at once.

## What the server has to do

- **Strongly consistent reads and listings.** Once a `PUT` or a delete has been answered, every `GET` and `LIST` asked
  for afterwards, from any machine, shows its effect. A page of a listing also has to show objects that were all there
  at the same moment.
- `CopyObject`, listings in the order of the bytes of the keys that honour `start-after`, and in them the MD5 of each
  object as its `ETag`.

**MEGA does not document that consistency.** [The tests](../measurements-s3.md#horas-seguidas-desde-dos-máquinas), a few
hours from two machines that probably shared a connection, saw no failure. That is no proof, and nothing was tried from
another network or region, or against a degraded server.

Before its first write, each backend tries these out and fails with `ErrorKind::Refused` if the server gets them wrong.
That only turns down a server that fails almost always: one that fails now and then passes.

## Enable it

Only the `s3` driver has it. In code:

```rust
use s3db::{Arbitration, BackendConfig, S3Params, build_backend};

let mut params = S3Params::new("my-bucket", "key-id", "secret".to_string().into());
params.endpoint_url = Some("https://s3.example.com".into()); // your server's
params.experimental_arbitration = Some(Arbitration::Ballots);
let backend = build_backend(&BackendConfig::S3(params))?;
```

Or in a config file:

```toml
driver = "s3"
bucket = "my-bucket"
endpoint_url = "https://s3.example.com"
access_key_id = "key-id"
secret_access_key = "secret"
experimental_arbitration = "ballots"
```

Add `region`, `path_style` and [`time_servers`](history-ttl-gc.md#a-wrong-clock) as your server needs.

- **Give it a bucket of its own, empty to begin with.** The first write marks it with `.conf/s3-arbitration.json`, and
  everything else goes under `.s3db-ballots/` and `.s3db-ballots-data/`. A bucket that has other objects is refused.
- **Every process that uses the bucket needs the option and the same `endpoint_url`.** Without the option, this release
  refuses to write or delete there or to open a database (`ErrorKind::Config`), but **its plain reads find the bucket
  empty**. Older releases see it empty and **do write to it**.
- To start or stop using the mode, copy the data to another bucket while nobody writes. Deliver the
  [write queue](cache-and-spool.md#write-spool) first: what was queued one way isn't delivered the other way.
- Credentials need to list, read, write and delete, also under `.conf/s3-delete-probe/`. Reading may have to finish a
  write that somebody left halfway: with read-only credentials such a read fails with `ErrorKind::Unconfirmed`.

Everything that goes through a `Backend` works: collections, blobs, keyrings, databases, the write queue and the
[resilience layers](cache-and-spool.md).

## What your application has to do

### Run the sweep

Each write removes what it replaces. A process that dies, or a call that is dropped, can leave old values, deleted ones
or uploaded files in the bucket. Only `sweep` removes them for sure, so call it now and then, once a day for example,
from one process:

```rust
use s3db::arbitration::sweep;

let report = sweep(backend.as_ref()).await?;
if !report.is_complete() {
    eprintln!("sweep left something: damaged {:?}, failed {:?}", report.damaged, report.failed);
}
```

- It can run while others read and write, and changes no value.
- It goes by the store's clock and leaves for a day (more for large files) what a live process may still be writing;
  `too_recent` counts those. It also leaves them if the server's time is missing or the clocks disagree.
- A `Backend` of your own that wraps this one and lists in another task makes it do nothing.

### Handle `Unconfirmed`

`ErrorKind::Unconfirmed` means that the write or delete may or may not have happened. Here **it can come without any
failed request**, when several processes write one key at once:

| Call | What it does when in doubt |
|---|---|
| `Collection::put` and `update` with history | look in the history of the entry; `Unconfirmed` if that can't tell |
| `Singleton::put` and `update`, `WriteCoalescer::write_confirmed` | read the key: `Ok` if it has what they wrote, else `Unconfirmed` |
| `Backend::put_cas`, collections `without_history()` | may return `Unconfirmed` |
| `Collection::delete`, `clear_expiry`, the releases of an index | read the key: done if nothing is there, else `Unconfirmed` and what is there stays |

The next three writes to a key still tell whether an earlier one was stored, so such a doubt is left only if there have
been more since, or if the key was being created. As anywhere,
[don't repeat an `update`](entities-and-collections.md#read-modify-write) that ended `Unconfirmed`
unless applying it twice is harmless: read the value first, or store an operation id in it.

A call also ends `Unconfirmed` if others keep taking its turn: it gives up after 8 tries, or about two minutes. Those
don't count against the circuit breaker.

## What it costs

| Operation, nobody else at the key | Requests |
|---|---|
| Read | 1 `LIST` and 1 `GET` (1 `LIST` if absent). Each `get_range` too |
| Create or replace | 3 `LIST` and 2 `PUT`, plus 1 batch delete when replacing |
| Delete | 3 `LIST`, 2 `PUT` and 2 batch deletes; `delete_many` shares the batch deletes among keys |
| List | a page of at most 499 keys |
| First write of a backend | 37 requests more, for the check |

- **Delete rate.** MEGA S4 takes some [50 changes per second in the whole bucket](../measurements-s3.md#cuántos-cambios-acepta-por-segundo),
  each object written or deleted being one. A create takes 2, a replacement 4 and a delete 6, so `delete_many` does 7 or 8
  keys per second there, and slows other writes meanwhile.
- **Latency.** With one writer, a [prototype](../measurements-s3.md#también-escribir-una-clave-propia-y-después-listar)
  took 0.47 s per write (median) and 3.4 s at p95, from a home connection.
- **Contention.** With the same prototype, all writers of one key together got one write through every 0.8 s with 2, 2.9 s
  with 4 and 9 s with 8. There is no upper bound on how long one of them waits for its turn, short of giving up.
- **Keys** can take up to 879 bytes, counting 2 for each character up to `"` (space, `!`, `"` and control characters).
  Longer ones fail with `ErrorKind::Refused`.
- **Values** can have up to 5 GiB, with `put_cas` or `put_stream`.
- **Space.** Each key takes two objects, one of them empty. While `put_stream` runs, the file is in the bucket twice, as
  it is uploaded apart and copied to its key. It also reads the local file twice.
- `forget_key` goes over the whole bucket twice more, and needs to write to it.

## Limits that remain

- The consistency of the server is assumed, not checked. If it fails once, a confirmed write can be lost, and nothing
  tells.
- If the server keeps other bytes of the same length than were sent, and answers that all went well, only the writer can
  tell, and sends the value again. Until then, or until the next write if the writer dies, others read the damaged value
  (a sealed one doesn't open).
- A value that loses bytes after it was stored can make the key go back to the one before, or to absent, with a warning
  in the log.
- Anyone who can write to the bucket can damage it. A made-up object with the highest possible turn number stops a key
  (`ErrorKind::Corrupt`) until you delete that object by hand.
- Several machines over hours, other networks and a degraded server are little or not tested. See
  [what was measured](../measurements-s3.md).
