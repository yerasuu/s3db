# s3db

Typed, encrypted, CAS-consistent database over S3-compatible object storage (S3, R2, or a plain local directory). A `Backend`, a passphrase, and typed values in and out is the whole surface — no daemon, no coordination service.

Full reasoning and trade-offs for everything below live in the module docs (`cargo doc --open`). This is the map, not the territory.

## Quickstart

```rust
use s3db::{BackendConfig, Cas, Collection, build_backend};
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize, Default)]
struct User {
    email: String,
}

const USERS: Collection = Collection::new(".conf/users"); // .conf/users/<name>.json

async fn set_email(config_text: &str, passphrase: &str, email: &str) -> anyhow::Result<()> {
    let cfg: BackendConfig = toml::from_str(config_text)?;
    let backend = build_backend(&cfg)?;
    let cipher = s3db::bootstrap::get_or_create_cipher(backend.as_ref(), passphrase).await?;

    let (user, etag) = USERS.get::<User>(backend.as_ref(), &cipher, "alice").await?;
    let mut user = user.unwrap_or_default();
    user.email = email.to_string();
    if USERS.put(backend.as_ref(), &cipher, "alice", &user, etag.as_deref()).await? == Cas::Conflict {
        anyhow::bail!("alice changed since it was read");
    }
    Ok(())
}
```

`config_text` is TOML such as the example under [Backends](#backends); this snippet also needs `anyhow`, `serde` and `toml` as dependencies of your crate.

## Backends

| `driver` | Params |
|---|---|
| `s3` | `S3Params { bucket, region, endpoint_url, access_key_id, secret_access_key, path_style }` |
| `r2` | `R2Params { bucket, account_id, access_key_id, secret_access_key }` |
| `local` | `LocalParams { bucket, engine }` — a filesystem directory, `engine = "redb"` (single file, real ACID CAS) or the deprecated `"files"` |

With `engine = "redb"` one backend instance owns the database file: it takes the lock on its first operation and keeps it until dropped. Any other opener fails while it does, whether a second process, `s3db-inspect` against a live directory or a second backend built in the same process. Share one `Arc<dyn Backend>` instead.

Every tuning type — `ResilienceConfig`, `CacheConfig`, `GcConfig`, `ExpiryConfig`, `LsmMaintenanceConfig`, `MemoryBudget`, `EncryptionMode` — loads from the same config file, `#[serde(default)]` so it only spells out what it changes:

```toml
driver = "s3"
bucket = "novels"
access_key_id = "..."
secret_access_key = "..."

[encryption]
mode = "enabled"

[resilience]
local_dir = "./local"   # SpooledBackend's write-intent journal
max_concurrent_get = 128
```

**A serialized config is secret material** — these types derive `Serialize`, so writing one out puts every credential in the clear. Set file permissions accordingly.

## Encryption

On by default, XChaCha20Poly1305 (or AES-256-GCM) with an Argon2id-derived key, one salt per bucket. `EncryptionMode::Disabled` needs an explicit opt-out and gives up tamper-evidence along with confidentiality — see `bootstrap`/`cipher`'s module docs for the AEAD framing and how it survives an algorithm change without re-sealing everything.

## Resilience stack (opt-in)

```rust
let backend = s3db::resilience::build_resilient_backend(raw_backend, config, metrics);
```

`MeteredBackend -> SpooledBackend -> CachedBackend -> RetryBackend -> ThrottledBackend -> driver`. Spooling (durable local write-intent) is unconditional for any driver that isn't already `local` — see `resilience`/`spool`'s module docs for the composition order and why. `cache::TypedCache<T>` is the opt-in alternative that caches decrypted values instead of raw bytes.

**Reads can be stale across processes.** The stack always caches raw bytes, and nothing tells it about writes made elsewhere, so a `get` can return a replaced or deleted version for up to `resilience.cache.ttl` (30 s by default). A CAS write on a stale etag still comes back `Cas::Conflict`, but do not act on a `get` alone, as in a permission check or a check before an unconditional `delete`: use a backend without this cache, or set `ttl = 0`.

**An `Err` from a conditional write may still have been applied.** The S3/R2 driver gives `put_cas` and `delete_cas` a single attempt. `RetryBackend` (part of the stack above) retries and re-reads to recognise its own write; with the bare driver from `build_backend`, as in the quickstart, re-read before retrying.

**Upgrading from 0.6.3 or older with a `disk` cache:** those versions wrote their files straight into the cache `dir`. They are no longer removed, so delete them by hand once; the `s3db-cache-*` subdirectories are the current cache's.

## Storage primitives

- **`Collection`** — one object per entity, CAS'd, with `update` (CAS retry loop), `put_versioned` (history), soft-`delete`/`restore` (tombstones).
- **`Singleton`** — same shape, one fixed key.
- **`Blob`** — a value spanning several objects past the 256 KiB single-object cap, still addressed and CAS'd as one thing.
- **`SecondaryIndex`** / **`MultiIndex`** — unique and non-unique lookup pointers.
- **`ShardedIndex`** — `SecondaryIndex` that spreads across shards for a hot index, with online, two-phase rebalancing. Behind a `CachedBackend`, another process can see a layout change up to one cache TTL late, and the uniqueness guarantee is late with it.
- **`#[derive(Entity)]`** (from `s3db-macros`) — generates the `Collection`/`SecondaryIndex`/claim-resolve-release boilerplate above from field attributes.

```rust
#[derive(Serialize, Deserialize, Default, Entity)]
#[entity(collection = ".conf/users")]
struct User {
    #[entity(key)]
    username: String,
    #[entity(index)]
    email: Option<String>,
}
```

Object keys sort as bytes — `ordinal::encode_u64`/`encode_i64` give fixed-width names so numeric order matches lexicographic order.

## Transactions

- `txn::run` — several create-only writes as one all-or-nothing unit; `txn::recover_stale` sweeps a crash mid-transaction.
- `txn_update::run_update` — the same for a mix of creates and updates, on drivers without a native transaction (`redb`'s `AtomicBackend` skips this entirely).

## Maintenance (all opt-in)

- `migrate` — versioned schema rewrites per collection, resumable from a stored cursor. Stop writers while one runs. Archived versions keep the old shape unless `migrate_history` rewrites them too, which destroys the originals.
- `gc::sweep` / `MaintenanceScanner` — tombstone purge, history pruning, expiry, run together across every registered collection.
- `ttl` — deadline-in-the-key expiry, identical on every driver.
- `backup::backup_collection`/`restore_collection` — logical backup/restore, fuzzy-snapshot consistency. `backup_blobs`/`restore_blobs` do the same for a `Blob`. Archived versions are not included.
- `snapshot::ReadSnapshot` — best-effort, time-bounded point-in-time reads over a collection's history.
- `key_rotation` — rotate the data key and its passphrase without losing access to what's already encrypted. It is chosen when the bucket is created: a keyring bucket is not interchangeable with a `bootstrap` one, and `bootstrap::change_passphrase` does not work on it.
- `spool` — local write-intent journal, already wired in by `build_resilient_backend` for non-local drivers; replaying what a crash left is your call (`SpooledBackend::recover_pending`). It replaces the deprecated `wal::put_cas_with_wal`.

## LSM tables (opt-in)

`lsm::Table` — WAL + memtable + SSTables + compaction, for rows instead of one-object-per-entity. A table has one writer. To have a second one refused across machines, opt in with `TableConfig::with_writer_lease` and renew the `WriterLease` on your own timer; it is not a fence, since a holder whose lease expired can still write until it notices. Every other process reads through `Table::open_read_only`. Drive `lsm::maintenance::tick` from your own timer.

The WAL takes one writable handle at a time: a second `Table::open` on the same `wal_path`, in this process or another, fails until the first is dropped. The lock is an advisory one on a `<wal_path>.lock` file, which is left in place on purpose; do not delete it while the table is open. On a filesystem without file locks the table opens anyway, with a warning and without this check.

## Everything else

`BatchLoader` (bounded concurrent fan-out), `HealthProbe` (real round-trip readiness), `WriteCoalescer` (debounced writes), `RequestCache` (per-request cache), `s3db-inspect` (CLI for looking at a bucket by hand), `rest::serve` (read-only HTTP browser, behind the `rest` feature).

## Raw primitive

`Backend::list_page(prefix, after, limit)` — a portable, stateless cursor (a key, not an opaque token) that `payload::delete_prefix`/`count_prefix` and everything above builds on. Wire format is MessagePack, always encrypted except `.conf/encryption.json` itself.
