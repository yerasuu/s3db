# s3db

[![CI](https://github.com/yerasuu/s3db/actions/workflows/ci.yml/badge.svg)](https://github.com/yerasuu/s3db/actions/workflows/ci.yml)
[![License: MPL 2.0](https://img.shields.io/badge/license-MPL--2.0-blue)](LICENSE)

A typed, encrypted database that lives in object storage (Amazon S3, Cloudflare R2) or in a local directory,
with compare-and-swap consistency. It is a Rust library: there is no daemon, no coordination service and no extra
port. You bring a bucket and a passphrase, and read and write your own types.

## Features

- **Typed collections** with optimistic concurrency, history, soft delete and restore.
- **Encryption at rest** by default: XChaCha20-Poly1305 or AES-256-GCM, keys derived with Argon2id, optional zstd.
- **Unique and non-unique indexes**, including sharded ones that rebalance online.
- **Transactions** across several objects, on stores that have none.
- **LSM tables** for row-shaped data: write-ahead log, SSTables, compaction and typed columns.
- **Operations**: migrations, garbage collection, expiry, backup and restore, key rotation.
- **Resilience stack**: retries, circuit breaker, throttling, caching, and a local queue for writes that can wait out an outage.

## Status

Pre-1.0. A minor release may break the API or the stored format; read [the changelog](CHANGELOG.md) before
upgrading. The S3 and R2 drivers are tested against simulated behaviour, **not against the real services**: try
your own setup before trusting it with data.

Coming from 0.7.1? Read [Upgrading to 0.8.0](docs/upgrading/0.8.0.md) before the first write of the new release.

## Crates

| Crate | What it is |
|---|---|
| [`s3db`](crates/s3db) | The database, with the `s3db-inspect` and `s3db-local-migrate` tools |
| [`s3db-crypto`](crates/s3db-crypto) | The encryption primitive, usable on its own |
| [`s3db-macros`](crates/s3db-macros) | `#[derive(Entity)]`, which writes the collection and index code for a struct |

Requires Linux, the only system it builds for, and Rust 1.97 or newer.

```sh
cargo add s3db
```

The [`s3db` README](crates/s3db/README.md) has a quickstart and a tour of the API.

## Documentation

The [wiki](docs/wiki/README.md) covers each topic in turn: backends and their limits, collections, indexes,
transactions, encryption, backups, the command-line tools and more.

## Security

Read [what encryption does not protect](crates/s3db/README.md#security) before choosing
s3db for sensitive data. To report a vulnerability, see [SECURITY.md](SECURITY.md).

## Design notes

Longer records of why things are built this way, written in Spanish before or during implementation. Where they
differ from the code, the module documentation is right.

- [`docs/s3db.md`](docs/s3db.md): faults of an earlier design and the fixes proposed (historical).
- [`docs/s3db-fulldb-roadmap.md`](docs/s3db-fulldb-roadmap.md): the LSM engine over object storage.
- [`docs/s3db-commit-log.md`](docs/s3db-commit-log.md): the protocol of the commit log planned for 0.9.0.
- [`docs/s3db-local-mode.md`](docs/s3db-local-mode.md): the local mode backed by `redb`.

## License

[MPL-2.0](LICENSE): a program that uses these crates may be closed source; changes to
their own files stay open. Versions up to 0.7.1 were published under AGPL-3.0-or-later.
