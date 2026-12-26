# Configuration and backends

[Wiki index](README.md)

## Drivers

| `driver` | Parameter struct | Store |
|---|---|---|
| `s3` | `S3Params` | Amazon S3 and S3-compatible servers |
| `r2` | `R2Params` | Cloudflare R2 |
| `local` | `LocalParams` | a directory on this machine |

The S3 and R2 drivers are tested against simulated behaviour, not against the real services. Try your own setup.

`build_backend(&BackendConfig)` returns the bare driver. For a remote store see
[cache, spool and resilience](cache-and-spool.md).

```rust
use s3db::{BackendConfig, R2Params, S3Params, build_backend};

for text in [
    "driver = \"r2\"\nbucket = \"b\"\naccount_id = \"a\"\naccess_key_id = \"k\"\nsecret_access_key = \"s\"",
    "driver = \"s3\"\nbucket = \"b\"\nendpoint_url = \"http://localhost:9000\"\npath_style = true\nallow_insecure_http = true\nallow_unconditional_delete = true\naccess_key_id = \"k\"\nsecret_access_key = \"s\"",
    "driver = \"local\"\nbucket = \"/var/lib/app\"\nengine = \"redb\"",
] {
    let config: BackendConfig = toml::from_str(text)?;
    build_backend(&config)?;
}

// In code. The parameter structs are `#[non_exhaustive]`: build them with `new` and set fields.
let mut params = S3Params::new("b", "k", "s".to_string().into());
params.region = Some("eu-west-1".into());
let s3 = BackendConfig::S3(params);
let r2 = R2Params::new("b", "account", "k", "s".to_string().into()).with_allow_unconditional_delete(true);
```

### `s3` parameters

| Key | Default | Meaning |
|---|---|---|
| `bucket`, `access_key_id`, `secret_access_key` | required | |
| `region` | none (`us-east-1` is used) | |
| `endpoint_url` | none (AWS) | for another S3-compatible server |
| `path_style` | `false` | path-style addressing |
| `allow_insecure_http` | `false` | required for an `http://` endpoint |
| `allow_unconditional_delete` | `false` | see [conditional deletes](#conditional-deletes) |

`r2` takes `bucket`, `account_id`, `access_key_id`, `secret_access_key` and `allow_unconditional_delete`.

### `local` parameters and engines

`bucket` is the directory. `engine` selects the on-disk format:

| Engine | Format | Notes |
|---|---|---|
| `redb` | one database file, `s3db.redb` | ACID; several processes can write; native [atomic batches](transactions.md#one-native-transaction-redb) and [range scans](queries-and-indexes.md#range-queries) |
| `files` | one file per key, plus sidecars `<key>.s3dbrev` and `<key>.s3dblock` | **deprecated, but still the default when `engine` is omitted** |

A directory belongs to one engine; each refuses a directory holding the other's data. To move from `files` to `redb`,
use [`s3db-local-migrate`](command-line-tools.md#s3db-local-migrate). The `redb` engine creates its database next to
unrelated files, so a `files` directory copied without its sidecars and `.conf/encryption.json` opens as an empty
bucket.

Neither engine is for a directory shared between machines (NFS and the like).

## Limits

### All drivers

| Limit | Value |
|---|---|
| One object (serialized value, before sealing) | `MAX_OBJECT_BYTES`, 256 KiB. Larger values: [`Blob`](blobs-and-streaming.md) |
| Nesting of a stored value | fewer than 256 levels of arrays or maps |
| Name of a new entry or blob | 512 bytes |
| Entry and blob names (each `/`-separated component) | no empty, `.` or `..` component; no component starting with `.`; no `\` or control characters |

### S3

- General purpose buckets only (directory buckets don't list in key order).
- Use an unversioned bucket: in a versioned one, deleted and expired entries stay readable by version id.
- The credentials need `s3:ListBucket` besides read, write and delete; without it every read of an absent key fails.
- Keys of at most 1024 bytes; keys with characters XML 1.0 can't carry are refused.
- `put_stream` uploads with one `PutObject`, so it stops at 5 GiB.

### R2

- One write per second to the same key (answers `429`, which the resilience stack retries).
- Conditional `DELETE` is not listed as supported by Cloudflare: see below.

### MinIO and RustFS (through `s3`)

- At most 255 bytes between two slashes. A longer key fails with `ErrorKind::Refused`.
- RustFS also refuses empty, `.` and `..` parts and some control characters.
- MinIO ignores `If-Match` on `DELETE` (seen on RELEASE.2025-10-15); RustFS 1.1.0 honoured it when tried.
- **MinIO does not list a key that lies below another object's key.** With entries `par` and `par.json/kid` in one
  collection, listings leave out the second, and so do backups, migrations and `reencrypt`. On a store that does this
  a new name with a part before a `/` that ends in `.json`, or in the suffix of the collection, is refused
  (`ErrorKind::Refused`), and `forget_key` always refuses, since an earlier version may have stored one. The drivers
  find out once, by trying. How to look for hidden entries and what isn't covered:
  [the README](../../crates/s3db/README.md#keys-on-minio-and-rustfs).

### `files` engine

- A path is a file or a directory, so keys `a` and `a/b` can't both exist.
- Path components are limited by the filesystem (usually 255 bytes).
- Versions are kept in `<key>.s3dbrev`. A damaged one makes the object unreadable (`ErrorKind::Corrupt`) until
  repaired with `LocalBackend::repair_counters` or `s3db-inspect repair-counters --apply`.
- A write whose future is dropped, or whose process dies, is stored whole or not at all. In the second case the old
  value may have a new etag: a `put_cas` with the one from before is then a `Cas::Conflict`, so read again.

## Conditional deletes

`delete` of an entry or blob is "archive, then delete only if unchanged". The `s3`/`r2` drivers probe once whether the
endpoint honours `If-Match` on `DELETE` (writing and removing a small object under `.conf/s3-delete-probe/`). Where it
doesn't:

- `Collection::delete`, `Blob::delete`, `ttl::expire_due`, `ShardedIndex::begin_rebalance` and `Backend::delete_cas`
  return an error. A refused `Collection::delete` leaves the entry, plus a tombstone marked `Pending` that
  `gc::sweep` retries and that makes `reencrypt` skip the entry. Settle it with `restore`, a new write, or the flag
  below followed by `gc::sweep`.
- With `allow_unconditional_delete = true` the driver reads the object again and deletes it with a plain request.
  **A write landing between those two requests is lost, with no error and no archived copy.** Rebalancing and direct
  `delete_cas` calls still fail.
- What the crate has to undo or release by itself (the keys of a failed `txn::run`, the locks of `run_update`, index
  claims) needs no flag and loses no write. The object is replaced, with `If-Match`, by a **marker**: the 20 bytes
  `s3db deleted object` and a newline. The `s3`/`r2` drivers take it for no object: reads don't find it, listings leave
  it out and a create replaces it.
  - Markers stay until their key is created again: one small object for each key released, a lock for every key ever
    given to `run_update` among them. Such a release is a `PUT` where a `DELETE` would do, and creating over a marker
    takes two `PUT`s and a `HEAD`.
  - s3db 0.7.x reads a marker as a damaged object, and other tools list it. To clean up, stop every process that uses
    the bucket and delete the objects with exactly that body.

## Config files

`BackendConfig`, `ResilienceConfig`, `CacheConfig`, `GcConfig`, `ExpiryConfig`, `LsmMaintenanceConfig`,
`MemoryBudget` and `EncryptionMode` are all `Deserialize`, with any serde format. Durations are integers in
milliseconds under keys ending in `_ms`. Unknown keys are errors.

```rust
use s3db::{BackendConfig, EncryptionMode, ExpiryConfig, GcConfig, LsmMaintenanceConfig, ResilienceConfig};

#[derive(serde::Deserialize)]
struct AppConfig {
    #[serde(flatten)]
    backend: BackendConfig,
    #[serde(default)]
    resilience: ResilienceConfig,
    encryption: EncryptionMode, // pass to `bootstrap::get_or_create_cipher_for`
    #[serde(default)]
    gc: GcConfig,
    #[serde(default)]
    expiry: ExpiryConfig,
    #[serde(default)]
    lsm: LsmMaintenanceConfig,
}
```

```toml
driver = "s3"
bucket = "novels"
region = "eu-west-1"
access_key_id = "AKIA..."
secret_access_key = "..."

[encryption]
mode = "enabled"
algorithm = "x_cha_cha20_poly1305"

[resilience]
local_dir = "./local"
max_concurrent_get = 128
base_backoff_ms = 100

[resilience.circuit_breaker]
failure_threshold = 5
open_duration_ms = 10000

[resilience.cache]
ttl_ms = 30000
max_entries = 10000
max_bytes = 268435456

[resilience.cache.backing]
kind = "redb"
dir = "./local/cache"

[gc]
tombstone_retry_age_ms = 60000
history_max_age_ms = 7776000000

[expiry]
soft = true

[lsm]
flush_even_if_small = true
```

**A serialized config contains the credentials in clear text** (these types are also `Serialize`). Protect the file.
`s3db::compat::config::upgrade_tree` renames keys of older releases; see
[migration](backup-restore-migration.md#buckets-and-configs-from-older-releases).

## Writing your own backend

`s3db::Backend` is an async trait (use `async_trait`): `get`, `put_cas`, `delete`, `delete_many`, `list_prefix`,
`get_range` and `as_any` are required. `delete_cas` and streaming have provided bodies that return a permanent error.
Tag errors no retry can fix with `s3db::backend::permanent`. A decorator should forward `evict`, `get_uncached`,
`as_atomic`, `as_range` and above all `as_spool`, or [key rotation](encryption-and-key-rotation.md) will not see the
spool underneath. See the trait's rustdoc for the contract of each method.
