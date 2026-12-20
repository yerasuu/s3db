# Changelog

## v0.6.3

### Backend drivers

- `Backend::delete_cas(key, expected_etag)`: a compare-and-delete that
  removes a key only while it still holds the version the caller read, and
  returns `Cas::Conflict` otherwise (a missing key included). A
  read-modify-delete no longer discards a write that landed between its
  read and its delete.
- `local` (both engines) checks and deletes under the same lock or
  transaction as `put_cas`. `s3`/`r2` send `DeleteObject` with `If-Match`:
  an S3-compatible endpoint that ignores that header deletes
  unconditionally and the client can't tell, so check the endpoint
  (a `DELETE` with a wrong `If-Match` must answer `412`).
- A `Backend` implemented outside this crate gets an error from
  `delete_cas` until it implements it, never a silent unconditional delete.

### Resilience

- `RetryBackend` retries `delete_cas` like `put_cas`: when a retry
  conflicts and the key is gone, the first attempt landed and the call
  returns `Ok`.
- `SpooledBackend::delete_cas` drops this instance's queued writes to the
  key only when the delete lands, so a later sweep can't recreate it; on a
  conflict they stay queued. The conditional delete is never spooled itself.

## v0.6.2

### Resilience

- `spool::SpooledBackend::recover_pending` no longer replays an intent whose
  `put_cas` is still in flight in the same process: each op id is claimed
  by its writer before the intent is recorded and by a sweep before a
  replay. A sweep racing a write could land it first, hand the writer a
  `Cas::Conflict` for its own write, and make a read-modify-write retry
  (`Collection::update`, a counter) apply it twice.
- `SpooledBackend::put_cas` reads the key back when the remote call fails:
  if it holds the exact body just sent, the write landed with its reply
  lost, the intent is cleared and the call returns `Ok(Cas::Ok)`.
- `recover_pending` checks the key before replaying: one already holding
  the intent's exact body is cleared without a write.
- `SpooledBackend::delete`/`delete_many` drop this instance's queued writes
  to those keys before deleting, so a later replay of a "must not exist"
  (`expected_etag = None`) write can't recreate a deleted key.
- Still undetectable (documented in `spool`): a write whose outcome stayed
  unknown (remote call and read-back both failed, crash, cancellation) that
  did land, and whose key another process deleted before the next sweep.

### Security

- `spool` and `cache` `redb` files are owner-only (`0600`); they were left
  at the umask mode, exposing key names to other accounts.
- `local` files driver: `validate_key` allow-lists normal path components,
  closing a Windows drive-prefix/root escape from the bucket directory.
- `rest`: 500 responses no longer echo the error chain to the (unauthenticated)
  client; a malformed `?after=` is a 400.

### Dependencies

- Everything updated to latest, including `redb` 5 and `lru` 0.19.

## v0.6.1

### Resilience

- `spool::SpooledBackend`: one `redb` file per instance
  (`<spool_root>/<random>.redb`) instead of a fixed `spool.redb`. `redb`
  locks its file exclusively, so a second backend on the same directory —
  in the same process or another one — failed every `put_cas` with
  "Database already open".
- `SpooledBackend::recover_pending` also adopts sibling files nobody holds
  open and older than `MIN_ORPHAN_AGE` (60 s), replays them onto its own
  `inner`, and deletes each once drained. Picks up a pre-0.6.1
  `spool.redb` the same way.
- `WriteSpool` removes its own file on drop when nothing is pending.
- `ResilienceConfig::local_dir`: documented as one directory per backend.

## v0.6.0

### Backend drivers

- Dropped the Azure and GCS drivers: `azure.rs`, `gcs.rs`,
  `BackendConfig::Azure`/`::Gcs`, `AzureParams`/`GcsParams`, and their
  crate dependencies are gone. `local`, `s3` (and `r2`, the same driver)
  remain.

### Local storage

- `local::FilesBackend`: closed the live-race half of its two-file CAS
  tear — reads now take a shared flock, writes an exclusive one, so a
  concurrent reader can no longer observe a data file and its rev
  sidecar mid-update. The crash-only tear (a kill between the two writes)
  is unchanged; only `RedbBackend` closes that one.
- `local::RedbBackend`: the bucket directory and `s3db.redb` are now
  created owner-only (0700/0600).
- `bin/s3db-local-migrate`: added a verify pass — every migrated key is
  read back from the new `redb` file and compared byte-for-byte against
  the original before the tool reports success.

### Transactions

- `txn_update::apply`: `already_ours` now decrypts and compares
  plaintext instead of comparing ciphertext, which was never equal
  across two seals of the same value (each seal uses a fresh random
  nonce) — recovery re-running an already-applied op no longer
  spuriously conflicts with its own prior write.

### Resilience

- `resilience::build_resilient_backend` now returns a `ResilientBackend`
  exposing the `SpooledBackend` handle it wires in, so callers can drive
  `recover_pending()` themselves.
- `wal::put_cas_with_wal` is deprecated in favor of
  `spool::SpooledBackend`, which retries automatically instead of only
  diagnosing.

### Performance

- `collection::put_versioned` now writes the archived version's body and
  its `archive_history_timestamp` concurrently; the live put still runs
  strictly after both, since `ReadSnapshot::get` falls back to the live
  value when no archived version is retired yet.

### Logging

- Replaced bare `eprintln!`/`println!` call sites with structured
  `tracing::warn!`, one target per module (`cache.rs`, `s3.rs`,
  `collection.rs`, `local/files.rs`, `local/redb_backend.rs`).
