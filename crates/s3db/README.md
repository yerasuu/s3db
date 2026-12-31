# s3db

A typed, encrypted database that lives in object storage (Amazon S3, Cloudflare R2, S3-compatible servers) or in a
local directory, with compare-and-swap consistency. It is a Rust library: there is no daemon, no coordination service
and no extra port; you bring a bucket and a passphrase, and read and write your own types.

It is **pre-1.0**: a minor release may break the API or the stored format. The S3 and R2 drivers are tested against
simulated behaviour, **not against the real services**.

## Is it for you?

Good for:

- Application state that fits "one object per entity": users, settings, jobs, documents, with optimistic concurrency,
  history and soft delete.
- Several processes or machines sharing data through a bucket, with no database server to run.
- Data whose *contents* the storage provider must not read.
- Small local deployments that may move to a bucket later: the same API runs on a directory.

Not good for:

- Queries, joins or server-side filtering: you read by name, list a collection, or keep an index.
- Low latency or high write rates: every operation is one or more requests to the store, and R2 takes about one write
  per second to the same key.
- Transactions that need isolation: readers can see them half done (see [below](https://github.com/yerasuu/s3db/blob/v0.8.1/crates/s3db/README.md#what-081-does-not-guarantee)).
- Hiding metadata: object names, sizes, times and unhashed index values stay visible to whoever hosts the bucket.
- Large data: one object holds 256 KiB, a `Blob` 64 MiB by default, and bigger files need the `streaming` feature,
  which gives raw bytes without compare-and-swap.
- A directory shared between machines over NFS or the like.

## Install

```sh
cargo add s3db@0.8 anyhow
cargo add serde --features derive
cargo add tokio --features macros,rt-multi-thread
```

It builds for Linux only, and needs a Tokio runtime and **Rust 1.97** or newer. Both cargo features are off by default:

| Feature | Adds |
|---|---|
| `streaming` | `Backend::put_stream` / `get_stream` for files too large to hold in memory |
| `rest` | `s3db::rest::serve`, a read-only HTTP browser for looking at data by hand |

`cargo install s3db` installs the tools `s3db-inspect` (look at and convert a bucket) and `s3db-local-migrate`
(move a local directory to the `redb` engine).

## Quick start

A complete program, on a local directory:

```rust
use s3db::{BackendConfig, Cas, Collection, LocalEngine, LocalParams, build_backend};
use serde::{Deserialize, Serialize};

#[derive(Clone, Serialize, Deserialize, Default)]
struct User {
    email: String,
}

const USERS: Collection = Collection::new("users"); // users/<name>.json

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let backend = build_backend(&BackendConfig::Local(LocalParams::new("./data", LocalEngine::Redb)))?;
    let passphrase = std::env::var("S3DB_PASSPHRASE")?;
    // Initializes an empty bucket. Later starts should use `open_cipher` or `open_pinned_cipher`.
    let cipher = s3db::bootstrap::get_or_create_cipher(backend.as_ref(), &passphrase).await?;

    let (user, etag) = USERS.get::<User>(backend.as_ref(), &cipher, "alice").await?;
    let mut user = user.unwrap_or_default();
    user.email = "alice@example.org".into();
    // Writes only if nobody else has since the read (`None`: only if it doesn't exist).
    if USERS.put(backend.as_ref(), &cipher, "alice", &user, etag.as_deref()).await? == Cas::Conflict {
        anyhow::bail!("alice changed since it was read");
    }
    println!("saved {}", user.email);
    Ok(())
}
```

To use a bucket, only the backend changes. It is usually read from a config file (`BackendConfig` is `Deserialize`):

```toml
driver = "s3"            # or "r2", "local"
bucket = "novels"
region = "eu-west-1"
access_key_id = "..."
secret_access_key = "..."
```

**A serialized config is secret material**: these types are also `Serialize`, so writing one out puts the credentials
in clear text. Protect the file.

| `driver` | Store | Notes |
|---|---|---|
| `s3` | Amazon S3, S3-compatible servers (`endpoint_url`) | the server must honour conditional `PUT` (`If-Match`, `If-None-Match`), also for simultaneous writes; s3db checks it before its first write and refuses to write if it doesn't |
| `r2` | Cloudflare R2 | one write per second to a key |
| `local` | a directory | `engine = "redb"` (recommended), or `"files"`, deprecated but **still the default when omitted** |

Limits and quirks of each, MinIO and RustFS included:
[configuration and backends](https://github.com/yerasuu/s3db/blob/v0.8.1/docs/wiki/configuration-and-backends.md).

**On S3 or R2, wrap the backend in the resilience stack** (retries, circuit breaker, throttling, cache, and a local
queue for writes that can wait):

```rust
let config = s3db::ResilienceConfig::default(); // the spool goes in ./local
let stack = s3db::build_resilient_backend(backend, config, Arc::new(s3db::NoopMetrics));
if let Some(spool) = &stack.spool {
    spool.recover_pending().await?; // at startup and periodically: delivers what you gave to `spool.enqueue`
}
let backend = stack.backend; // use this everywhere
```

Its cache makes **reads stale across processes** for up to 30 s. A compare-and-swap on a stale etag still conflicts,
but never decide anything on a plain `get` (a permission check, a check before a `delete`): set `ttl_ms = 0` or use a
backend without the cache. See
[cache, spool and resilience](https://github.com/yerasuu/s3db/blob/v0.8.1/docs/wiki/cache-and-spool.md).

## Concepts

In the fragments below, `backend` is an `Arc<dyn Backend>`, `b` is `backend.as_ref()`, `cipher` is a `Cipher`, and the
code is inside an `async fn` returning `anyhow::Result<()>`.

| You need | Use |
|---|---|
| One object per entity | `Collection`, or `#[derive(Entity)]` on a struct |
| Exactly one object | `Singleton` |
| A value over 256 KiB | `Blob` |
| Lookup by a field | `SecondaryIndex` (unique), `MultiIndex` (one to many), `ShardedIndex` (hot) |
| Several writes together | `txn::run`, `run_update` |
| Many small rows, range scans | `lsm::Table` |

### Collections

```rust
use s3db::Update;

USERS.put(b, &cipher, "bob", &User::default(), None).await?; // Cas::Conflict if "bob" exists
// Read-modify-write with a retry loop. The closure can run more than once.
USERS
    .update(b, &cipher, "bob", |user: &mut User| {
        user.email = "bob@example.org".into();
        Ok(Update::Write)
    })
    .await?;
let versions = USERS.list_versions(b, "bob").await?; // replaced values are archived
USERS.delete(b, &cipher, "bob").await?;              // soft delete
USERS.restore::<User>(b, &cipher, "bob").await?;
let names = USERS.list_names(b).await?;
```

History is on by default and **grows without bound** until `GcConfig::history_max_age` is set and garbage collection
runs; `without_history()` turns it off. **A delete is not erasure.** More:
[entities and collections](https://github.com/yerasuu/s3db/blob/v0.8.1/docs/wiki/entities-and-collections.md).

### `#[derive(Entity)]` and indexes

```rust
use s3db::Entity; // the derive macro and the trait

#[derive(Serialize, Deserialize, Default, Entity)]
#[entity(collection = "accounts")]
struct Account {
    #[entity(key)]
    username: String,
    #[entity(index)]
    email: Option<String>,
}

let ana = Account { username: "ana".into(), email: Some("ana@example.org".into()) };
ana.put(b, &cipher, None).await?;
assert!(ana.claim_email(b, &cipher).await?); // `false`: the address is taken
let found = Account::find_by_email(b, &cipher, "ana@example.org").await?;
```

Writing **doesn't maintain indexes**: claim after `put`, release before changing a value or deleting. An indexed value
is part of an object name, readable by anyone who can list the bucket, unless the index is hashed
(`#[entity(index(segment = "hashed"))]`). Backups don't include indexes. More:
[queries and indexes](https://github.com/yerasuu/s3db/blob/v0.8.1/docs/wiki/queries-and-indexes.md).

### Transactions

```rust
use s3db::{txn, txn::TxnOp};
use std::time::Duration;

let ops = vec![
    TxnOp::create(USERS.key("carol")?, &User::default())?,
    TxnOp::create(USERS.key("dan")?, &User::default())?,
];
let outcome = txn::run(b, &cipher, ops).await?; // Cas::Conflict: some key exists, nothing is left
txn::recover_stale(b, &cipher, Duration::from_secs(300)).await?; // undoes what a crash left
```

`txn::run` creates only; `run_update` mixes creates and updates and has its own recovery, `recover_stale_updates`.
For the entries of a collection, build the ops of `run_update` with `Collection::put_op`: they keep
history, and nothing else in a transaction does. More:
[transactions](https://github.com/yerasuu/s3db/blob/v0.8.1/docs/wiki/transactions.md).

### Blobs

```rust
use s3db::Blob;

const PAGES: Blob = Blob::new("pages");

PAGES.put(b, &cipher, "home", &vec![0u8; 1_000_000], None).await?;
let (bytes, etag) = PAGES.get(&backend, &Arc::new(cipher.clone()), "home").await?;
```

A write that dies halfway leaves parts that only `sweep_all_orphan_parts` removes. More:
[blobs and streaming](https://github.com/yerasuu/s3db/blob/v0.8.1/docs/wiki/blobs-and-streaming.md).

### LSM tables

```rust
use s3db::lsm::{Acknowledge, Table, TableConfig, WriterAccess};

let config = TableConfig::new(backend.clone(), cipher.clone(), "tables/events", "events.wal".into());
let table = Table::open(config, WriterAccess::SingleProcess, Acknowledge::InLocalLog).await?;
table.put(b"k1".to_vec(), b"v1".to_vec()).await?;
let rows = table.scan(Some(b"k"), None).await?;
table.flush().await?; // only now are the rows in the bucket
```

A table has one writer (`WriterAccess::Leased` enforces it across machines). With `Acknowledge::InLocalLog`,
**losing the machine loses every row not flushed**; `InBucket` publishes before returning, at three or four requests
per flush. Typed columns, secondary indexes, compaction and log recovery:
[LSM tables](https://github.com/yerasuu/s3db/blob/v0.8.1/docs/wiki/lsm-tables.md).

### Maintenance and operations

**Nothing runs by itself**: there is no scheduler. Expiry, garbage collection, transaction recovery, spool delivery,
orphan sweeps, lease renewal and compaction happen when you call them. Passes over many objects return `Ok` with a
report of what was left: check `is_complete()`.

| Task | Call | Guide |
|---|---|---|
| Expiry, tombstones, history pruning | `ttl::set_ttl`, `MaintenanceScanner` | [history, expiry and GC](https://github.com/yerasuu/s3db/blob/v0.8.1/docs/wiki/history-ttl-gc.md) |
| Backup, restore, schema migrations | `backup`, `migrate` | [backup and migration](https://github.com/yerasuu/s3db/blob/v0.8.1/docs/wiki/backup-restore-migration.md) |
| Encryption modes, key rotation | `bootstrap`, `key_rotation` | [encryption](https://github.com/yerasuu/s3db/blob/v0.8.1/docs/wiki/encryption-and-key-rotation.md) |
| Classify failures | `ErrorKind::of` | [errors](https://github.com/yerasuu/s3db/blob/v0.8.1/docs/wiki/errors.md) |
| Look at a bucket | `s3db-inspect`, `rest::serve` | [command line](https://github.com/yerasuu/s3db/blob/v0.8.1/docs/wiki/command-line-tools.md), [REST](https://github.com/yerasuu/s3db/blob/v0.8.1/docs/wiki/rest-browser.md) |

## Guarantees and limits

**Consistency.** Collections, singletons and blobs are written with compare-and-swap: a write that loses returns
`Cas::Conflict`, which is not an error. That is per object. Two reads are two instants, and listings plus reads are not a snapshot.

**Durability.** On a bucket, an acknowledged write is as durable as the provider makes a `PUT`. Locally it is on disk
when the call returns. LSM rows follow the `Acknowledge` you choose. An `Err` from a write **may still have been
applied** (the reply was lost), so read before retrying, but it is never applied later. Only `SpooledBackend::enqueue` leaves a
write for later, with a weaker promise: see
[the write spool](https://github.com/yerasuu/s3db/blob/v0.8.1/docs/wiki/cache-and-spool.md#write-spool).

### What 0.8.1 does not guarantee

- **What readers see during a transaction.** Except on the `redb` engine, a transaction is all-or-nothing in how it
  ends, not in what others read meanwhile: some keys can appear without the others, and `txn::run` can show values
  that are undone later. See
  [what readers see](https://github.com/yerasuu/s3db/blob/v0.8.1/docs/wiki/transactions.md#what-readers-see-meanwhile).
- **Queued creations across machines.** A creation given to `SpooledBackend::enqueue` can bring back a key that was
  deleted meanwhile from another machine or through another spool directory. Ordinary writes can't.
- **Hidden keys on MinIO.** MinIO leaves a key that lies below another object's key (`par.json/kid.json` next to
  `par.json`) out of listings, so backups, migrations and key rotation would miss it. s3db refuses to create such
  names there and `forget_key` always refuses, but entries stored by earlier versions, and keys you write yourself,
  are not covered. See
  [keys on MinIO and RustFS](https://github.com/yerasuu/s3db/blob/v0.8.1/docs/wiki/configuration-and-backends.md#minio-and-rustfs-through-s3).
- **Real S3 and R2.** Both drivers are tested against simulations only. Try your own setup before trusting it with
  data.
- **Point-in-time backups.** Entries in a backup can be from different instants of the run.

On stores that ignore conditional `DELETE` (R2, MinIO), or fail to apply it to a write under way, deletes leave a
small marker object in place of the key, and a direct `Backend::delete_cas` returns an error: call `delete_object_cas`
instead, which works on every built-in driver.

## Security

Object bodies are encrypted and authenticated by default (XChaCha20-Poly1305 or AES-256-GCM, a random data key wrapped
under an Argon2id key derived from your passphrase). `EncryptionMode::Disabled` gives up tamper detection along with
confidentiality.

**What encryption does not protect.** The provider, or anyone who can access the bucket, still:

- **sees** object names, indexed values (unless hashed), sizes, timestamps and expiry deadlines. Put nothing secret in
  a name, a prefix, a member or an unhashed index value. Full list:
  [what stays visible](https://github.com/yerasuu/s3db/blob/v0.8.1/docs/wiki/encryption-and-key-rotation.md#what-stays-visible);
- can **delete** objects, hide them, or put back an **older version** of one, without being detected;
- can **empty the bucket**, which `get_or_create_cipher` then initializes again as a new one, with no error. After the
  first run, open with `open_cipher` or `open_pinned_cipher`, which never create one.

**Use a different passphrase for every bucket, and pin each bucket.** Encryption proves that a passphrase holder wrote
the data, not that you are looking at the right bucket: whoever hosts two buckets under one passphrase can serve either
as the other, and without a pin nothing detects it.

```rust
use s3db::CipherAlgorithm;
use s3db::bootstrap::{bucket_fingerprint, get_or_create_cipher, open_pinned_cipher};

// First run only. Keep the pin where whoever hosts the bucket can't change it.
get_or_create_cipher(b, passphrase).await?;
let pin = bucket_fingerprint(b, passphrase).await?;
// Every later start.
let cipher = open_pinned_cipher(b, CipherAlgorithm::default(), passphrase, &pin).await?;
```

Also:

- **Back up `.conf/encryption.json`**: without it nothing can be decrypted. A hashed index also needs a copy of
  `.conf/index-hash.json`. Backups include neither.
- Changing the passphrase does **not** revoke a leaked one: an old copy of `.conf/encryption.json` still unwraps the
  same data key. Use key rotation.
- Passphrases are **not Unicode-normalised**: normalise non-ASCII ones (NFC or NFKC) yourself, always the same way.
- AES-256-GCM must not seal more than 2^32 times under one key, and the count is per process. Read
  [the nonce limit](https://github.com/yerasuu/s3db/blob/v0.8.1/docs/wiki/encryption-and-key-rotation.md#aes-256-gcm-nonce-limit)
  before choosing it.
- **Errors and reports quote entry names and object keys**, indexed values included. Don't log them or return them to
  clients if those are private.
- `rest::serve` has **no authentication** and serves decrypted data: keep it on loopback.

To report a vulnerability, see
[SECURITY.md](https://github.com/yerasuu/s3db/blob/v0.8.1/SECURITY.md).

## Upgrading

Every release reads what the ones before it wrote, back to v0.1.0, but older releases can't read everything this one
writes. Coming from 0.7.x, read
[upgrading to 0.8.0](https://github.com/yerasuu/s3db/blob/v0.8.1/docs/upgrading/0.8.0.md) **before the first write**.
To check and convert a bucket, see
[upgrading from older releases](https://github.com/yerasuu/s3db/blob/v0.8.1/docs/wiki/upgrading-from-older-releases.md).

## Links

- [Wiki](https://github.com/yerasuu/s3db/blob/v0.8.1/docs/wiki/README.md)
- [API reference](https://docs.rs/s3db)
- [Changelog](https://github.com/yerasuu/s3db/blob/v0.8.1/CHANGELOG.md)
- [`s3db-crypto`](https://crates.io/crates/s3db-crypto), [`s3db-macros`](https://crates.io/crates/s3db-macros)

## Licence

[MPL-2.0](https://github.com/yerasuu/s3db/blob/v0.8.1/LICENSE): a program that uses this crate may be closed source;
changes to its own files stay open. Versions up to 0.7.1 were published under AGPL-3.0-or-later.
