# s3db wiki

Documentation for developers who use `s3db`: a typed, encrypted database kept in object storage (Amazon S3,
Cloudflare R2, S3-compatible servers) or in a local directory, with compare-and-swap consistency.

These pages describe the source tree they are in. For what differs from an earlier release, and what to do before
upgrading, see [upgrading to 0.8.0](../upgrading/0.8.0.md). The API reference is `cargo doc --open`; where a page and
the module documentation disagree, the module documentation is closer to the code.

## Reading order

Start here:

1. [Getting started](getting-started.md): install, open a bucket, read and write a value.
2. [Configuration and backends](configuration-and-backends.md): drivers, their limits, config files.
3. [Entities and collections](entities-and-collections.md): `Collection`, `Singleton`, `#[derive(Entity)]`.
4. [Queries and indexes](queries-and-indexes.md): listing, unique and non-unique indexes, hashed and sharded ones.
5. [Errors](errors.md): what failures look like and how to classify them.

Then what your application needs:

6. [Transactions](transactions.md)
7. [History, expiry and garbage collection](history-ttl-gc.md)
8. [Blobs and streaming](blobs-and-streaming.md)
9. [LSM tables](lsm-tables.md)
10. [Databases](databases.md): `s3db::db`, the new engine, under construction
11. [Servers without atomic conditions](ballots-mode.md): the experimental ballots mode, for MEGA S4 and the like

Before going to production:

12. [Encryption and key rotation](encryption-and-key-rotation.md)
13. [Cache, spool and resilience](cache-and-spool.md)
14. [Backup, restore and migration](backup-restore-migration.md)
15. [Upgrading from older releases](upgrading-from-older-releases.md)

Reference:

16. [Command-line tools](command-line-tools.md)
17. [REST browser](rest-browser.md)
18. [Bucket layout](bucket-layout.md)

## Three rules that apply everywhere

- **A conflict is not an error.** A conditional write that loses returns `Cas::Conflict`: read again and decide.
- **Names are not encrypted.** Object names, indexed values (unless hashed), sizes and times are visible to whoever
  hosts the bucket. See [what stays visible](encryption-and-key-rotation.md#what-stays-visible).
- **Nothing runs by itself.** The crate has no scheduler: expiry, garbage collection, transaction recovery, spool
  delivery, lease renewal and compaction happen when you call them.

## About the examples

The examples are fragments. Unless one shows more, `backend` is an `Arc<dyn Backend>`, `cipher` a `Cipher` (an
`Arc<Cipher>` where a call asks for one), `b` is `backend.as_ref()`, and the code is inside an `async fn` returning
`anyhow::Result<()>`.
