# Changelog

## Unreleased

### Licence

- The three crates are now under MPL-2.0 instead of AGPL-3.0-or-later. A program that
  uses them may be closed source; if you change their files and distribute the result,
  those files stay under the MPL. Versions up to 0.7.1 stay under the AGPL.

### Breaking changes

- `reindex`, on every kind of index, returns `Ok` when it finds damaged objects, no
  longer the error of the first one. What was indexed stays in the counts, and the
  damaged objects are in the new `ReindexReport::unreadable`, each an
  `UnreadableObject` with its `key`, the `kind` of its error and the error as text.
  **Check the new `ReindexReport::is_complete` where you only had `?`**: until it is
  `true`, somebody else can claim a value that an entry has. The store failing is
  still an error, and so is a `ShardedIndex` whose layout record is damaged.
- `gc::sweep` and `MaintenanceScanner::run` return `Ok` when they find damaged
  objects, no longer the error of the first one, so what they did isn't lost. The
  tombstones and entries they couldn't read are in the new `GcReport::unreadable`,
  tombstones written by a newer version of this crate included, with
  `ErrorKind::Config`. So are an entry that can't be read when a delete of it that
  wasn't confirmed is tried again, also without `history_max_age`, and the tombstone of
  an earlier delete that can't be read and is still there. **Check the new `is_complete` of `GcReport` or
  `MaintenanceReport` where you only had `?`**: it is `false` if anything couldn't be
  read or finished. `ExpiryReport` has one too. The store failing is still an error.
  `GcReport` is no longer `Copy`.
- `Blob::sweep_all_orphan_parts` returns `Ok` when it finds a blob whose manifest can't
  be read, or an object among the parts under a name no blob can have. It used to stop
  there with an error, in every sweep, so the blobs after it were never swept. It now
  goes on and has them in the new `SweepReport::unreadable`, with `ErrorKind::Config`
  for a manifest written by a newer version of this crate and `ErrorKind::Refused` for
  one whose key the store can't hold; no part of those blobs is deleted. **Check
  `SweepReport::is_complete` where you only had `?`**: it is also `false` with any of
  them. The store failing is still an error, and so is a manifest that can't be read in
  `Blob::sweep_orphan_parts`, which sweeps one blob. `SweepReport` is no longer `Copy`.
- `compat::apply`: a damaged tombstone no longer makes `Step::SettleDeletes`
  `StepOutcome::Failed`. The step is `Done` with its count, and the tombstone is in
  `ApplyReport::unmigrated`, so the report still isn't complete.
- `restore_collection` returns a `RestoreReport` instead of the `BackupManifest`,
  which is its `manifest` field. `undated_versions` counts the archived versions
  whose time the backup has lost to damage, until now only said in the log.

- `CacheConfig::max_bytes` defaults to 256 MiB instead of no limit, which let a
  full cache take about 2.5 GiB. Set it to keep more, or to `None` (`null` in
  JSON) for no limit.
- `ttl::now_ms` and `ExpiryAt` are no longer public: the TTL calls take
  `SystemTime` and `Duration`, and `expiry_of` reads a deadline.
- The duration keys of the configuration are named after their unit, and the
  config types reject keys they don't know instead of ignoring them. The values
  are still milliseconds and the Rust fields keep their names; nothing stored in
  the bucket changes. To upgrade, rename in your config files:

  | Section | Old key | New key |
  |---|---|---|
  | `GcConfig` | `tombstone_retry_age` | `tombstone_retry_age_ms` |
  | `GcConfig` | `tombstone_purge_age` | `tombstone_purge_age_ms` |
  | `GcConfig` | `history_max_age` | `history_max_age_ms` |
  | `ResilienceConfig` | `base_backoff` | `base_backoff_ms` |
  | `CircuitBreakerConfig` | `open_duration` | `open_duration_ms` |
  | `CacheConfig` | `ttl` | `ttl_ms` |

  An old name is now an error, as is any other unknown key, in `GcConfig`,
  `ExpiryConfig`, `ResilienceConfig`, `CircuitBreakerConfig`, `CacheConfig`,
  `CacheBacking`, `LsmMaintenanceConfig`, `MemoryBudget`, `BackendConfig` (and so
  the `--config` file of `s3db-inspect`), `S3Params`, `R2Params`, `LocalParams`,
  `EncryptionMode` and `CompressionStrategy`. A `BackendConfig` flattened into
  your own struct gets every key that struct doesn't name, so it now refuses
  them; don't flatten a second catch-all next to it.
- `Blob::sweep_orphan_parts` and `sweep_all_orphan_parts` take the minimum age as
  a `Duration` and return an error below `MIN_ORPHAN_PART_AGE` (60 s): a smaller
  one could remove the parts of an upload in flight, leaving a blob that can't be
  read. To upgrade, `60_000` becomes `Duration::from_secs(60)`.
- `Blob`'s fields are private. Set them with `Blob::new`, `with_part_bytes` and
  `with_max_total_bytes`, and read them with `prefix()`, `part_bytes()` and
  `max_total_bytes()`.

- `Segment` and `SecondaryIndex` are no longer `Copy`, because the new
  `Segment::Hashed` holds the bucket's hash secret. Clone them where they were
  copied (`segment.clone()`, cheap), and add an arm for `Segment::Hashed(_)` to
  any `match` on a `Segment`. Constants such as
  `const BY_EMAIL: SecondaryIndex = SecondaryIndex::new(..)` work as before.

- `run_update` names the lock of a key longer than 187 bytes by its SHA-256, so
  that it fits the 255 bytes a path segment may take. Don't run 0.7.x and 0.8.0
  writers over such keys at the same time: neither sees the other's lock. Run
  `recover_stale_updates` before upgrading.

- `#[derive(Entity)]` generates trait methods instead of inherent ones, so they no
  longer collide with the struct's own. `get`, `put`, `create_op`, `delete`,
  `list_keys`, `write_key` and `COLLECTION` are in the new trait `s3db::Entity`;
  the methods of the `#[entity(index)]` fields and their `<FIELD>_INDEX` constants
  are in a trait generated next to the struct, with its visibility and named after
  it: `UserIndexes` for `User`. To upgrade:
  - Calls stay the same, except `release_<field>` below. Where they are made, add
    `use s3db::Entity;` (the same import as the macro's) and, for index methods
    outside the struct's module, `use crate::model::{User, UserIndexes};`.
  - A struct with a method of its own of the same name, which didn't compile,
    now does, and `user.put(...)` is its own: `Entity::put(&user, ...)` is the
    trait's.
  - The struct has to be `Send` and `Sync`.
  - The crate has to depend on `s3db` under that name: the generated code says
    `::s3db`, no longer whatever `s3db` is in scope. It no longer needs `anyhow`.
- The generated `release_<field>` takes the cipher, as in
  `user.release_email(&backend, &cipher)`, and returns `bool`. It used to free the
  claim without looking at whose it was, so an entity whose `claim_<field>` had
  returned `false` freed the real owner's. It now leaves another entity's claim
  alone and returns `false`. `User::EMAIL_INDEX.release(&backend, raw)` still
  frees it whoever holds it.
- `spool::RecoveryReport` has a new field, `skipped_files`, and is now
  `#[non_exhaustive]`: it can no longer be built or matched field by field
  outside the crate. Read its fields, or start from `RecoveryReport::default()`.

- LSM tables: `Table::open` and `SecondaryLsmIndex::open` take a second argument,
  `WriterAccess`, that says what keeps a second writer off the table, since two of
  them silently corrupt it. `TableConfig::lease` and
  `TableConfig::with_writer_lease` are gone. To upgrade:
  - `Table::open(config.with_writer_lease(lease))` becomes
    `Table::open(config, WriterAccess::Leased(lease))`.
  - `Table::open(config)` becomes `Table::open(config, WriterAccess::SingleProcess)`
    if no other process can ever write that table. Otherwise acquire a
    `WriterLease`, a different one for each table and index, and renew it on a
    timer with `Table::renew_lease`.
  - `open_read_only` doesn't change.
- LSM tables: opening with `WriterAccess::SingleProcess` fails while another
  writer holds a live lease on the table, or if the lease can't be read. An
  expired, released or absent lease opens as before. A process that stops using a
  lease has to release it (`Table::release_lease`) or wait out its TTL.
- LSM tables: a `WriterAccess::SingleProcess` writer is replaced by whoever opens
  the table after it, with a lease or without. It stores no lease that would have
  to be renewed or that a crash would leave behind, so it doesn't keep the next
  writer out; but two of them no longer mix their rows unnoticed:
  - The next `flush` or `renew_lease` of the earlier handle fails with
    `ErrorKind::Conflict` and publishes nothing, and the handle refuses writes from
    then on. Rows it acknowledged since its last flush stay in its log.
  - That log is refused at `Table::open`, even if the later writer never flushed.
    `Table::read_log` returns its rows.
    Flush before moving a table to another host or `wal_path`.
  - Opening writes `{root}/WRITER-LEASE.json` twice, and each flush reads it once.
    `renew_lease`, which did nothing on such a table, reads it too.
  - Processes on v0.7.x don't look at any of this: stop them first.
- LSM tables: the local log counts its records, so that one cut short exactly
  between two of them is noticed.
  - v0.7.x and older can't read a log begun by this version: from v0.4.1 on they
    refuse it with "holds a sealed frame that isn't a valid record". Before going
    back, flush and close every table and move its log away.
  - A log begun by an older version is read as before, and goes on without a count
    until the next flush, or until the table is opened with no rows left in it. Until
    then the older version can read it too.
  - `Table::open` fails with `ErrorKind::Corrupt` if acknowledged writes are missing
    at the end of the log, where it used to open without them. That includes a log cut
    in the middle of an acknowledged one, which passed for a write interrupted by a
    crash. One that was interrupted is still dropped, as before. If the disk or a
    virtual machine confirms writes that it doesn't keep, a power loss can now
    stop a table from opening. `Table::salvage_log` returns the rows still there,
    and `TableConfig::accept_lost_records` (off by default) opens the table without
    what is missing at the end.
  - An open that refuses the log no longer takes the table first. Before, every
    later open of that log was refused too, as older than another writer's.
  - What it can't tell: the loss of only the very last write, if the power also went
    right after it; a log emptied, deleted or cut within its first bytes; and an older
    copy of the whole file.
- `WriterLease` is no longer `Clone`. Renew the lease of an open table with
  `Table::renew_lease` instead of through a copy, which left the table with a stale
  one. If `Table::open` fails, acquire the lease again: the same holder id gets it at
  once.
- The `wal` module is gone: `put_cas_with_wal`, deprecated since v0.6.0, and
  `recover_stale`. Use `SpooledBackend`, which `build_resilient_backend` already
  adds, or plain `Backend::put_cas`. If you ever called `put_cas_with_wal`, its
  leftover records are under `.conf/wal/` and nothing reads them any more:
  `compat::apply` with `Step::RemoveWalRecords` removes them, and no data with them.
- LSM internals are no longer exported: `Manifest`, `ManifestEntry`, `Generation`
  and the `lsm::manifest` module, `Memtable`, `lsm::Wal`, `lsm::sstable::build` and
  `SSTableMeta`. `Table` is the way to read and write a table;
  `lsm::sstable::BlockIndexEntry` stays.
- `TableLocation::backend_id` is a `String`. `TableLocation::with_backend_id` and
  `BackendRegistry::register` take anything that converts into one, so ids can come
  from a config file. Compare the field with `==` as before, or borrow it where you
  need a `&str`.
- `Collection::put` and `Collection::update` (and with them `Entity::put`) and
  `put_with_index` always keep history: the value they replace is archived first,
  so that `ReadSnapshot`, `list_versions` and `get_version` see it, and creations
  record their time. `Collection::put_versioned`, which did this, is gone.
  Transactions (`txn::run`, `run_update`, `commit_batch`) and `Singleton` keep
  none, as before. To upgrade:
  - Replace `put_versioned` with `put`: the arguments are the same.
  - **History grows without bound by default**: one object with the whole old
    value, plus a small record, for each overwrite. `GcConfig::history_max_age` is
    still `None`: set it and run `gc::sweep`, or add `.without_history()` to the
    collection, `#[entity(collection = "…", without_history)]` with the derive.
  - Each overwrite makes two more reads and two more writes, and each creation one
    more write. For counters and other values rewritten all the time use
    `without_history()`, which keeps `put` and `update` as they were in v0.7.x.
    Every process writing to the collection has to use it.
  - An overwrite is now an error, with nothing written, if the old value can't be
    archived. That includes one that can't be decrypted: overwrite it through
    `without_history()`. During an outage it also means that `SpooledBackend`
    queues creations but no longer overwrites, which fail before they are sent:
    retry them.
  - Values replaced by `put` and `update` now outlive the entry, also after
    `delete_without_archive` or an expiry that isn't `soft`. Where they must not,
    use `without_history()`, or remove them with `forget_history_version`.
  - `migrate_entries` leaves archives in the old shape, so collections that had
    none may now need `migrate_history` too.
  - `Collection` has a private field: build it with `new`, `new_with_suffix` or
    `new_owned`, not with a literal.
- `ttl` takes and returns times as `SystemTime` and `Duration` instead of numbers of
  milliseconds: a TTL given to `set_expiry` was a deadline in 1970, and the entry was
  deleted. To upgrade:
  - `set_expiry(…, now_ms() + 60_000)` becomes
    `set_expiry(…, SystemTime::now() + Duration::from_secs(60))`, and
    `set_ttl(…, 60_000)` becomes `set_ttl(…, Duration::from_secs(60))`. A deadline
    you keep in milliseconds is `UNIX_EPOCH + Duration::from_millis(ms)`. One before
    1970 is an error, and one between two milliseconds is rounded up.
  - `expire_due(…, now_ms(), &config)` becomes
    `expire_due(…, SystemTime::now(), &config)`, and `expiry_of` returns
    `Option<SystemTime>`.
  - For a deadline that never comes, `u64::MAX` until now, use
    `set_ttl(…, Duration::MAX)`, or none at all.
- `expire_due` returns its report also when some entries couldn't be expired: they
  are in the new `ExpiryReport::failures`, each with its name and error. It used to
  return the first error and drop the report. **A `?` on it no longer notices them:
  check `failures`.** `Err` is left for due markers that can't be listed. The same goes
  for `MaintenanceScanner::run`, which now goes on with garbage collection and the
  other collections. `ExpiryReport` is `#[non_exhaustive]`, and it and
  `MaintenanceReport` are no longer `Copy`.
- `ExpiryConfig::soft` is `true` by default, also where a config file leaves it out:
  an expired entry can be brought back with `Collection::restore`, as a deleted one
  can. The value stays in the bucket until `GcConfig::history_max_age` prunes it,
  which is never unless you set it. To delete expired values for good, as before,
  pass `ExpiryConfig { soft: false }` (`soft = false` under your `ExpiryConfig`
  section), above all if they must not outlive their deadline.
- Deletes no longer hide that they failed: `SecondaryIndex::release_typed` and
  `MultiIndex::remove` return `Result<()>`, an error meaning that the claim or the
  member may still be there. `SecondaryIndex::try_release_typed` and
  `MultiIndex::try_remove`, which did this, are gone. `delete_object` returns
  `Result<DeleteOutcome>` instead of nothing. To upgrade:
  - Rename `try_release_typed` to `release_typed` and `try_remove` to `remove`: the
    arguments are the same.
  - Where you called the short names or `delete_object`, handle the result, or
    write `let _ = index.remove(...).await;` to go on ignoring it.
  - After `delete_object(...).await?` the key can still be there: it is gone if
    the outcome's `confirmed` equals its `attempted`.

- `Collection::forget_tombstone` returns `bool`, whether it removed the tombstone,
  and an error if the delete was refused or not confirmed. It used to answer `Ok(())`
  whatever happened. `GcReport` has two new public fields, `tombstones_forget_failed` and
  `tombstones_replaced`: code that builds or destructures one has to name them.

- `Collection::forget_history_version` returns `bool`, whether there was such a version
  to remove, and an error if its delete was refused or not confirmed: the version may
  still be there. It used to answer `Ok(())` whatever happened. `GcReport` has another
  new public field, `history_versions_prune_failed`.

Tables, logs, history and deadlines of v0.7.x open as they are.

- `backup`: `backup_collection`, `restore_collection`, `backup_blobs` and
  `restore_blobs` take a source and a destination of different types instead of two
  pairs of backend and cipher, and options instead of the `bool`. To upgrade:

  ```rust
  // 0.7
  backup_collection(&live, &cipher, &bucket, &bucket_cipher, &USERS, "daily", true).await?;
  restore_collection(&bucket, &bucket_cipher, &live, &cipher, &USERS, "daily").await?;
  // Now
  backup_collection(
      Source::new(&live, &cipher),
      Destination::new(&bucket, &bucket_cipher),
      &USERS,
      "daily",
      BackupOptions::default(),
  )
  .await?;
  restore_collection(
      Source::new(&bucket, &bucket_cipher),
      Destination::new(&live, &cipher),
      &USERS,
      "daily",
      RestoreOptions::default(),
  )
  .await?;
  ```

  `include_tombstones: false` is now `BackupOptions::default().without_tombstones()`.
  The two for blobs take a `BlobSource`, made from the same `&Arc`s as before;
  `backup_blobs` takes no options.
- `BackupManifest` has a new public field, `kind`: `Some(BackupKind::Collection)` or
  `Some(BackupKind::Blobs)`, and `None` in a backup taken by 0.7.x or earlier. Code
  that builds a `BackupManifest` has to set it. Old backups are restored as before.
- `put_with_index` takes what it writes as a `RowPut` and a `PointerPut` instead of
  eight arguments in a row, where two strings or two etags could be swapped and
  still compile. To upgrade:

  ```rust
  // 0.7
  put_with_index(&db, &cipher, &USERS, "ana", &ana, None, &BY_EMAIL, "ana@x.org", &"ana", None).await?;
  // Now
  put_with_index(
      &db,
      &cipher,
      RowPut::new(&USERS, "ana", &ana, None),
      PointerPut::new(&BY_EMAIL, "ana@x.org", &"ana", None),
  )
  .await?;
  ```
- `count_prefix` returns a `PrefixUsage { objects, bytes }` instead of a pair of
  `u64`. To upgrade, `let (objects, bytes) = count_prefix(..).await?` becomes
  `let PrefixUsage { objects, bytes } = count_prefix(..).await?`, and `.0` and `.1`
  become `.objects` and `.bytes`.
- `migrate_entries` and `migrate_history` take `&dyn Backend` and `&Cipher`, like
  `baseline`, instead of `&Arc`s, and `migrate_entries` no longer asks for an `Old`
  that is `Send + 'static`. To upgrade, pass `backend.as_ref()` for an
  `Arc<dyn Backend>`; `&cipher` stays as it was.
- `ReadSnapshot::get` is an error once the snapshot's `max_duration` is over, also if
  that happens during the read. `gc::sweep` may have pruned the version by then, and
  the newer value came back as the snapshot's. To upgrade, open snapshots for as
  long as they are read, and open another one when the read fails for this.
- `ReadSnapshot::close` takes the snapshot by value, so it can't be read afterwards,
  and returns `Result<()>`: an error if the lease's delete failed or wasn't
  confirmed. To upgrade, handle it, or write `let _ = snapshot.close(&backend).await;`
  to leave the lease to expire on its own.
- `Collection::delete`, `delete_without_archive` and the `delete` of
  `#[derive(Entity)]` return a `PurgeState` instead of nothing. `Purged` means that
  no delete is owed; `Pending`, that the entry is gone but the record of its delete
  couldn't be settled, which used to look the same. `gc::sweep` or another call
  finishes it. A delete the backend doesn't confirm is still an error. To upgrade,
  a function returning `Result<()>` that ended in
  `USERS.delete(&db, &cipher, "ana").await` now ends in `.await?;` and `Ok(())`.
- `Backend::put_stream` and `get_stream` always have a body, which fails with an error
  that isn't retried. A backend of your own that doesn't stream no longer needs them
  when some crate of the build enables the `streaming` feature. One that wraps
  another has to forward them: leaving them out compiles now, and hides that the
  inner one can stream. Upgrading takes no change.
- The public types are `#[non_exhaustive]`, so that a later release can add a field
  or a variant without breaking yours. What changes for you:
  - A `match` on one of these enums needs a `_ =>` arm: `BackendConfig`,
    `LocalEngine`, `CipherAlgorithm`, `EncryptionMode`, `CompressionStrategy`,
    `CacheBacking`, `BootstrapPolicy`, `MigrationOutcome`, `Value`, `ValueKind`,
    `Predicate`, `MemValue`, `Update`, `PurgeState`, `KeyEntropy`, `Segment`,
    `BatchOp`, `BatchOutcome`, `BackupConsistency`, `RestorePhase`,
    `LocalBackend`, `Rewrite` and `WriterAccess`. Building their variants doesn't
    change. `Cas` stays closed: `Ok` and `Conflict` are all there is.

    ```rust
    // Before
    match rewrite {
        Rewrite::Write(new) => store(new),
        Rewrite::Keep => skip(),
    }
    // Now
    match rewrite {
        Rewrite::Write(new) => store(new),
        Rewrite::Keep => skip(),
        _ => unexpected(),
    }
    ```
  - The types you build can no longer be written as struct literals, `..` included.
    Their fields are still public. Use the constructor and set what differs:

    | Type | Build it with |
    |---|---|
    | `S3Params` | `S3Params::new(bucket, access_key_id, secret_access_key)`, then set `region`, `endpoint_url`, `path_style`, `allow_insecure_http` |
    | `R2Params` | `R2Params::new(bucket, account_id, access_key_id, secret_access_key)` |
    | `LocalParams` | `LocalParams::new(bucket, engine)` |
    | `ColumnDef` | `ColumnDef::new(name, kind)` |
    | `RowPut`, `PointerPut` | `RowPut::new(collection, name, value, expected_etag)`, `PointerPut::new(index, raw, pointer, expected_etag)` |
    | `Era` (to compare with what `compat` reports) | `Era::new(since, until)` |
    | `ChangeEvent` (to test a `ChangePublisher` of your own) | `ChangeEvent::new(key, value)` |
    | `UpdateOp`, `TxnOp` | `UpdateOp::create`, `UpdateOp::update`, `TxnOp::create`, as since 0.7.0 |
    | `MemoryBudget` | `MemoryBudget::new(max_buffer_bytes)` |
    | `ListPage`, `DeleteOutcome` (in a `Backend` of your own) | `ListPage::new(entries, next_after)`, `DeleteOutcome::new(attempted, confirmed)` |
    | `ResilienceConfig`, `CircuitBreakerConfig`, `CacheConfig`, `GcConfig`, `ExpiryConfig`, `LsmMaintenanceConfig` | `Default::default()`, then set fields |
    | `TableConfig`, `TableLocation`, `Schema`, `Singleton`, `SecondaryIndex`, `MultiIndex` | their `new`, as before |

    So `GcConfig { history_max_age: Some(age), ..Default::default() }` becomes
    `let mut gc = GcConfig::default(); gc.history_max_age = Some(age);`. Reading
    them from a config file is unchanged. And for a `ChangeEvent`:

    ```rust
    // Before
    let event = ChangeEvent { key, value };
    // Now
    let event = ChangeEvent::new(key, value);
    ```
  - The types the crate hands back can't be built or destructured without `..`
    either: every `*Report`, `ReindexConflict`, `PrefixUsage`, `Tombstone`,
    `AppliedMigration`, `PendingRewrite`, `InProgress`, `SchemaState`,
    `BlobManifest`, `BackupManifest`, `RestoreProgress`, `SnapshotLease`,
    `LeaseRecord`, `FlushedSSTable`, `ColumnStats`, `BlockIndexEntry` and
    `ResilientBackend`. Read their fields; a test that needs one starts from
    `Default::default()`, which `BlockIndexEntry` doesn't have.
- `EncryptionConfig`, `KeyMaterial` and `ShardEpoch` are no longer exported. They are
  the stored form of `.conf/encryption.json` and of an index's `.shard-epoch.json`,
  and no public function took or returned them. To upgrade, read those objects
  with a struct of your own if you did.
- Dropping a `Cas`, a `DeleteOutcome`, an `UpdateReport`, a `MigrationReport`, a
  `RecoveryReport` or a `SweepReport` is a compiler warning (`#[must_use]`), an
  error under `-D warnings`: `put_cas(..).await?;` hid a `Conflict`, a write that
  didn't happen. To upgrade, look at the value, or write `let _ = ...;` where it
  really doesn't matter.
- The records this crate keeps in the bucket have a new public field,
  `format: RecordFormat`: `Tombstone`, `SchemaState`, `SnapshotLease`,
  `LeaseRecord`, `BackupManifest`, `RestoreProgress` and `BlobManifest`. See
  Upgrading and compatibility for what it stores.
- `key_rotation::forget_key` returns `ErrorKind::Conflict` while the spool of the backend
  it gets has writes queued, or files it can't look into because another backend has them
  open or they changed less than a minute ago. To upgrade, deliver the writes and stop the
  other processes that share the directory of the spool before calling it: see Backends.

### Upgrading and compatibility

- **Storage format:** every delete stores its tombstone under a key of its own,
  `<prefix>/.deleted/.by-hash/<SHA-256 of the name>/<order>-<random>.json`, instead of
  all those of a name sharing `<prefix>/.deleted/<name>.json`. So a plain delete can't
  take the tombstone of another delete, and stores without conditional deletes can
  remove old ones. To upgrade:
  - Stop every process of v0.7.x first. It doesn't find the new tombstones: its
    `restore` says there is nothing to restore, and its `gc::sweep` fails when it gets
    to one that is due. One that it writes afterwards counts as older than any new one.
  - Nothing else is needed. The tombstones already there are read as before by every
    call, and `compat::apply` moves them to keys of their own with
    `Step::MoveTombstones` (`move-tombstones` in `s3db-inspect`), run by default.
    There is no way back to the old keys.
  - Backups keep the layout they had. Those of older releases are restored as before.
  - If you read `.deleted/` yourself, use `Collection::list_tombstones`: the key no
    longer says the name, which is in the record.
- The crate's own records now store a format number, `format: 1`: transaction
  records and their locks, tombstones, migration state, writer and snapshot leases,
  deadlines, creation and archive times, backup and blob manifests, restore
  progress, rewrites of a migration, shard epochs and LSM manifests. Your values are stored as before.
  Records written by v0.7.x and older have no number and are read as they were;
  v0.7.x reads the new ones too, ignoring the field. A record with a higher number, from a later version that
  changed its meaning, is an error ("written by a newer version of s3db") in every
  call that reads it, and is left as it is: sweeps, recovery, restores and
  `reencrypt` no longer take one they can't read for a damaged record to step
  over, replace or delete. That only protects from this version on: v0.7.x has no
  such check.
- **Breaking, only with `CipherAlgorithm::Aes256Gcm`:** upgrade readers before
  writers. Everything written with AES-256-GCM, objects and streams, now has a
  format that v0.7.1 and older refuse to open ("unknown cipher algorithm"), never
  returning wrong data. There is no setting to keep writing the old one, so any
  upgraded process that writes counts as a writer: upgrade the read-only ones
  first, then stop the old writers, `gc::sweep` and other maintenance included,
  and start the new ones. A bucket created by this version with AES-256-GCM can't
  be opened at all by older ones, and rolling back leaves them unable to read what
  was written meanwhile.
- What AES-256-GCM wrote before stays readable, and nothing has to be encrypted
  again. It gets the new protection (see Security) when it is next written.
- The default XChaCha20-Poly1305 and unencrypted buckets keep their formats.
- The mark an expiry sweep leaves while it deletes an entry
  (`<prefix>/.expiry-at/<name>.json`) has a new `deadline_ms` field in its `claim`.
  Marks without it are read as before, and v0.7.x ignores it. To v0.7.x, the record
  left by a cancelled deadline on a store without conditional deletes is a deadline
  that never comes.
- **Older releases don't expire an entry whose deadline this one set, and their
  `expire_due` fails once it is due**, after expiring what they set themselves: stop
  their sweeps before the first write of this version, and after going back to one set
  those deadlines again. The due markers have new keys, each its own:
  `<prefix>/.expiry/<deadline>/.by-hash/<SHA-256 of the name>-<id>.json` instead of
  `<prefix>/.expiry/<deadline>/<name>.json`, with the name in them, and the deadline
  (`<prefix>/.expiry-at/<name>.json`) says which is its own in the new field `due_id`.
  Those already there are met as before, with nothing to migrate. If you read `.expiry/`
  yourself, the key no longer says the name.

### Security

- AES-256-GCM: every stored byte is now authenticated. 12 of the 24 bytes stored as
  nonce were neither used nor checked, so whoever controls the storage could change
  them, in objects and in each chunk of a stream, without an error. The contents
  couldn't be read or altered that way, but code that compares stored bytes to
  recognise its own write (the `WriterLease` of an LSM table, withdrawing a
  `ShardedIndex` claim, transaction rollback) could be misled.

- `backup`: `restore_collection` and `restore_blobs` refuse a destination that
  already holds entries, before writing anything. They used to write over them. To
  keep doing that, pass
  `RestoreOptions::default().on_existing(OnExisting::Overwrite)`. An interrupted
  restore, one begun by 0.7.x included, is still finished by running it again,
  whatever the options. `restore_blobs` has no cursor: it goes on if the blobs
  already there are the same as in the backup, and doesn't write those again.
  After `abandon_restore`, restoring another backup needs `Overwrite`.

- Errors and logs no longer quote the stored value that couldn't be decoded, nor a
  field name found in it (`invalid type: string "…", expected struct User`,
  now `invalid type: string`). Decrypted data could end up in your logs that way: look
  through the ones you keep. They still give the object's key, the kind of problem
  and, for `.conf/encryption.json`, the line and column.
  - The text of an error raised by your own `Deserialize` is replaced too, because it
    may quote the value. A `missing field` keeps the field's name unless that text
    is somewhere in the stored value.
  - `ErrorKind` and downcasting to `rmp_serde::decode::Error` or `serde_json::Error`
    work as before.
  - `SecondaryLsmIndex` no longer quotes a stored key it can't read, which holds the
    indexed value, and `s3db-inspect --config` a credential of the wrong type.

- `Blob`: a manifest that names the parts of another blob as its own is now
  `ErrorKind::Corrupt`, in `get`, `head`, `put`, the orphan sweeps, `backup_blobs` and
  `restore_blobs`. In a bucket without encryption, whoever can write to it could store
  one: `get` of `a` then returned the contents of `a/b`, and the next `put` of `a`
  deleted the parts of `a/b`. `Blob::delete` still removes a blob with such a manifest,
  and leaves the parts of the others.
  - A stray object right under `.parts/a/b/` no longer makes `put`, `delete` or an
    orphan sweep of `a` remove the parts of `a/b`.

- LSM tables: a `{root}/MANIFEST.json` that lists anything but SSTables of its own table
  is now `ErrorKind::Corrupt`, in `Table::open` and in every read, flush and compaction.
  In a bucket without encryption, whoever can write to it could store one: reads of a
  table then returned the rows of another, and its next compaction took them over and
  deleted the SSTables of the other.
  - Without encryption, a table copied to another root along with its manifest did open,
    reading the SSTables of the original, and compacting the copy deleted them. Such a
    copy is refused too: change the keys in its manifest to its own.

- `recover_stale_updates`: a record under `.conf/txn-update/` that says it is of another
  transaction than its key does is now `ErrorKind::Corrupt`, and stays where it is. In a
  bucket without encryption, whoever can write to it could store one: the sweep then
  released the locks of the transaction it named, or deleted its record, and with it
  the values of a committed `run_update` still to be written. The rest of the sweep goes
  on, and each call returns the error until you delete that record, which its message
  names. `txn::recover_stale` never went by that id.

- A change of `.conf/encryption.json` that returned an error is no longer applied later.
  `key_rotation::rotate`, `forget_key` and `forget_key_unchecked`,
  `bootstrap::change_passphrase` and `migrate_unwrapped_meta`, and the setup of a new
  bucket left their write in the spool (`SpooledBackend`, part of
  `build_resilient_backend` on `s3`/`r2`), and a later `recover_pending` delivered it. The
  bucket then changed its key and passphrase under a caller who had been told that it
  hadn't, who could be locked out, or lost a retired key that was still in use.
  - `recover_pending` drops such a write if v0.7.1 or older left it queued, with a warning
    in the log, and counts it in `resolved`. **Stop every process of those releases that
    shares the spool directory**: they still deliver it. If you missed a rotation or a
    passphrase change after an error, check which passphrase opens the bucket, and make
    the change again if you still want it.
  - After such an error the change may still have been stored, if only the store's answer
    was lost: keep both passphrases until the bucket has opened with one of them.
  - Nor is a change of the index hash secret (`.conf/index-hash.json`, new in this
    release) that failed. Completing a rehash late would hide the entries made since.

- Nor is anything else that would harm a caller who was told that it had failed. The spool
  delivered these too, days later if need be. They are no longer queued, so call them again
  after an error:
  - `Collection::delete` and `delete_without_archive`. The tombstone of a delete that said that
    nothing was deleted landed later, and the next `gc::sweep` deleted the entry.
  - `set_expiry`, `set_ttl`, `clear_expiry` and `expire_due`: an entry was deleted at a
    deadline that had failed to be set.
  - `migrate::baseline`, `abandon_migration`, `migrate_entries` and `migrate_history`. After an
    `abandon_migration` that had failed, the next run transformed again the entries already
    migrated.
  - `backup_collection`, `backup_blobs`, `restore_collection` and `restore_blobs`. A failed
    backup became a finished one, and a restore that had never begun was found unfinished, so
    the next one wrote over existing entries without `OnExisting::Overwrite`.
  - `Blob::put`: its manifest could land after `sweep_orphan_parts` had removed its parts, in
    place of a blob that was whole.
  - `ShardedIndex::begin_rebalance` and `complete_rebalance`, the lease, manifest and SSTables
    of an LSM table (a failed `WriterLease::acquire` kept every other writer out until it
    expired), and the values of a `run_update`, which are finished from its record.
  - `recover_pending` drops, as above, the tombstones, deadlines, backups, snapshot leases and
    records of a migration, restore or rebalance that v0.7.1 or older left queued. It can't
    tell the lease and manifest of an LSM table, a blob or an entry rewritten by a migration
    from other entries, and still delivers those. **After the upgrade, run it before
    `sweep_orphan_parts`, `sweep_all_orphan_parts` or `abandon_migration`.**
  - A collection made with `/.schema.json`, `/.restore.json` or `/.shard-epoch.json` for a
    suffix isn't spooled either.

### Backups

- `restore_collection` no longer reports a finished restore as failed when only the
  reply to its last delete was lost.
- `abandon_restore` works on a store without conditional deletes (R2, MinIO). It
  always failed there, so a restore whose backup was damaged or gone could neither be
  finished nor given up. It needs no setting: the record is checked right before a
  plain delete, and all that a checkpoint written in between can lose is that record.
- `restore_collection` no longer fails because the backup has a damaged record of when
  a version was archived. One that opened but made no sense was only found halfway, and
  that restore could never be finished. The version now comes back without its time,
  with a warning in the log, as one that never had any: a `ReadSnapshot` passes over
  it, and `gc::sweep` counts its age from when it first finds it, so it is not pruned
  early.
- If a newer version wrote that record, `restore_collection` refuses the backup before
  writing anything, with `ErrorKind::Config` instead of `ErrorKind::Corrupt`: restore
  with that version. The same goes for the backup's manifest, also in `restore_blobs`,
  its tombstones, creation times and deadlines, and for the record of an unfinished
  restore, also in `abandon_restore`.
- `restore_collection` replaces a damaged record of when a version was archived in the
  destination with the one the backup has. It used to stay, and no `gc::sweep` ever
  pruned that version.
- `backup_collection` fails if a record of when a version was archived opens but makes
  no sense (`ErrorKind::Corrupt`), as it did for one that doesn't open, or if a newer
  version wrote it (`ErrorKind::Config`). It copied them, and that only showed when the
  backup was restored. Delete the damaged object the error names; leave the newer one,
  and take the backup with that version. Of two such records of a version, only the one
  that counts is copied.
- `backup_collection` finishes a backup that an older release left interrupted with both
  records of when a version was archived. Run again under the same id, it failed with
  `ErrorKind::Conflict` over the one it doesn't copy any more.
- A backup to a store that leaves a name no room for `.json` (242 bytes or more in the
  last part of it on the `files` engine) holds the entry with such a name, live or
  deleted, with its creation time and its deadline. It failed. The value goes to
  `.by-hash/<SHA-256 of the name>.json` of the backup, and the rest to
  `.deleted/.by-hash/<SHA-256>/`, `.created/.by-hash/<SHA-256>.json` and
  `.expiry-at/.by-hash/<SHA-256>.json`, all with the name in them and only for those
  names. Older releases can't restore a backup that has any. A restore checks each against
  its key before writing anything. The collection restored into needs room for the entry:
  on the `files` engine, one with a suffix like `/.conf/config.json`.
- In the same way a backup on the `files` engine can hold both an entry named `a` and one
  named `a.json/b`. It failed, also when the second one appeared between an interrupted
  backup and running it again.
- `backup_blobs` holds a blob whose `<name>.json` the destination refuses: on the `files`
  engine, a name with 242 bytes or more in its last part or over 255 in any other, and one
  of two such as `a` and `a.json/b`, also when the second appeared between an interrupted
  backup and running it again. It failed. The blob goes to
  `.by-hash/<SHA-256 of the name>.json` of the backup, with the name in it, and its parts to
  `.by-hash/.parts/<SHA-256>/`, only for those names. Older releases can't restore a backup
  that has any. `restore_blobs` reads each whole and checks it against its key before
  writing anything. Restore them into S3, R2 or the `redb` engine: `files` has no room for
  a blob with such a name.
- `Blob::put` removes the parts it wrote when the store refuses the blob for its name. They
  stayed until `sweep_orphan_parts`.
- `restore_collection` refuses before writing anything a backup with a tombstone that
  isn't the one its key says. It was found out halfway.

### Backends

- `Backend::get_range` with a `len` of zero is an empty result on every driver, for
  an `offset` up to the object's size; `s3`/`r2` returned
  `ErrorKind::InvalidInput`. A missing key is `ErrorKind::NotFound` and a larger
  `offset` `ErrorKind::InvalidInput`, as on `files`. The `redb` engine now gives
  `ErrorKind::NotFound` for any range of a missing key, not `ErrorKind::Other`.
- `SpooledBackend::recover_pending` no longer reports `0` and `0` while writes
  may still be queued. The spool files it doesn't look into, those modified less
  than a minute ago or held open by another backend or sweep, are counted in
  `RecoveryReport::skipped_files`; run another sweep later for them.
- `SpooledBackend`: a write to a key that the server rejects, such as one with
  more than 255 bytes between slashes on RustFS or MinIO, is no longer queued. The
  caller got the error, but the write stayed in the spool for good, retried by
  every `recover_pending`. Any other failed write is still queued.
- `SpooledBackend::recover_pending` sets aside a queued write that the store can
  never hold, instead of retrying it for ever or, if the key was over 1024 bytes,
  dropping it. It is moved to a JSON file in the `rejected` directory of the spool,
  with its key, expected etag and body (in base64, sealed if it was); a warning
  names the file and the new `RecoveryReport::set_aside` counts it. Nothing deletes
  it afterwards: store the value under another key and delete the file.
- `SpooledBackend` over the `files` engine, where `a.json` and `a.json/b` can't both be
  stored:
  - A write to a key that is a directory of others is no longer queued. The caller got
    `ErrorKind::Refused`, but the write stayed in the spool for good, as the engine never
    removes a directory. `recover_pending` sets aside one it finds queued, as above.
  - A blob refused for such a clash no longer comes back after the other one is deleted.
    `Blob::put` had removed its parts, but its manifest stayed queued, and
    `recover_pending` stored it: a blob that was listed and couldn't be read.
  - Any other write below a stored object is still refused and queued: it is delivered by
    the first `recover_pending` after that object is deleted.
- Those files follow a key rotation. `key_rotation::reencrypt` seals them again
  under the new data key, and `scan_key_usage` and `forget_key` check them, so a key
  that one still needs isn't forgotten. They look at the spool of the backend they
  are given: pass the one from `build_resilient_backend` and run `reencrypt` from
  every machine that has a spool. New fields:
  `ReencryptReport::{set_aside_rewritten, set_aside_skipped, set_aside_unreadable}`
  and `KeyUsageReport::{set_aside_under_this_key, set_aside_unreadable}`, which
  `is_complete` and `is_unused` take into account. A file that no key opens makes
  `forget_key` refuse, as such an object does: move it elsewhere if it doesn't matter.
  A process that dies while writing one leaves a `.s3db-rejected-*.tmp` next to them,
  a copy that nothing needs: `recover_pending` and `reencrypt` delete it once it is a
  minute old and no process has it open.
  You can rename the files in that directory: what they hold tells, and not their name.
  On `s3`/`r2` they have a `store` field for that. Another file there that isn't one of
  them only stops a rotation if it ends in `.json`, still has the 32 hexadecimal digits of
  its name, starts as a write does (`{"key":"`, `{"store":"`) or has the name of its last
  fields in it (`"body"`, `"expected_etag"`), as one that was renamed and then damaged
  does; otherwise the log warns of it.
- New `Backend::as_spool`, through which a key rotation finds that spool under the
  layers around it. **If you wrap the stack in a `Backend` of your own, forward it**
  (`self.inner.as_spool()`). The provided body returns `None`, right for a driver;
  in a decorator it hides the spool, and `forget_key` can drop a key that a file
  there still needs.
- `key_rotation::forget_key` refuses while writes are queued in that spool, its own or
  left by a process that is gone, since they may be sealed under the key. Run
  `SpooledBackend::recover_pending` first. It also refuses while another backend has a
  file of that spool open, or one changed less than a minute ago, because what it holds
  can't be told. If several processes share a spool directory, stop the others, wait a
  minute and call it then. `forget_key_unchecked` still checks nothing, and is the way
  out if a key has to go whatever is lost.
- `scan_key_usage` and `reencrypt` count those queued writes too, in the new fields
  `KeyUsageReport::{queued, queued_files}` and `ReencryptReport::{queued, queued_files}`.
  `is_unused` and `is_complete` are `false` while there are any: `is_unused` could be
  `true` for a key that `forget_key` then refused to forget. The spool files that can't be
  looked into are in `unseen_files`, new in both reports, and make them `false` too.
- `forget_key` no longer misses a write under the old key that a sweep delivers while
  it checks. It waits for a `recover_pending` already running on the same backend, and
  looks at the spool again before it drops the key. No write waits for either.
- Nor does `reencrypt`, whose report could say `is_complete` over such a write. It goes
  over the bucket a second time if a spool file that was in use at first, or less than a
  minute old, was let go of meanwhile, and then encrypts that write too; one that is
  still queued by then counts in `queued`. `scan_key_usage` goes over it again as well.
- `reencrypt` no longer leaves in the spool a rewrite that it failed to store. It returns
  the error, as before, and the next run does it. Delivered days later, that rewrite could
  leave a pending delete in doubt.
- A sweep that adopted a spool file and couldn't deliver all of it made the file
  look new, so sweeps in the following minute left it out. They now count and
  retry it.
- `s3`/`r2`: `put_stream` waits at most 380 s for the answer to a file it has
  sent whole, and then tries again. It could wait for as long as the file was
  allowed to take to send: 1 h 48 min per 100 MiB, on each of its four attempts.
  A slow upload that keeps moving still isn't cut.
- `SpooledBackend`: a creation that ends in the error of a retried write that
  can't be confirmed is no longer queued. The store had answered that the key
  existed, so nothing was left to deliver, and `recover_pending` could create the
  key again after somebody deleted it. A creation that got no answer at all, as
  during an outage, is still queued.
- `SpooledBackend`: a creation that got no answer but did land no longer comes back
  if somebody else deleted the entry before `recover_pending` ran. On `s3`/`r2` it
  looks for the value in the entry's history, where `Collection::delete`, `put` and
  `update` leave it, and drops the queued write, with a log line, if it is there.
  Creations that never reached the store are still delivered. It costs a read or
  more per queued creation, one for each `/` in its key. Deletes that keep no
  copy, such as `delete_without_archive` or those of index claims, stores with
  SSE-KMS, and history already pruned are not covered: see the `spool` module.
- `files` engine: a write whose temporary file would have a path over the system's
  limit (4095 bytes on Linux) is now `ErrorKind::Refused`, like any other key too long
  for the file system. It happened up to 6 bytes below the limit with a key ending in a
  part of less than 7 bytes (`…/k`), or further below if the bucket is a relative path.
  The error looked like a passing one, so it was retried, counted by the circuit
  breaker and queued in the spool for good.
- `RetryBackend`: a `delete_cas` that had to be retried, and whose outcome can't be
  read back, is now an error. It was reported as `Cas::Conflict`, which says the key
  was not the expected version, so nothing was deleted by this call.

### Transactions

- `ReadSnapshot::open` checks that its lease is there when the store answers the
  write with a conflict, and fails if it isn't, instead of returning a snapshot
  that nothing protects from a sweep.
- **Breaking:** `UpdateReport` has `state: UpdateState` (`NotApplied`, `Applied`,
  `Unfinished`) in place of `applied: bool`, and is `#[non_exhaustive]`; use
  `is_committed()` where `applied` was read. A `run_update` that committed and then
  couldn't write every key returns `Unfinished` instead of an error, which looked
  like nothing had happened and invited running it again.

- `txn::run` and `txn::recover_stale` now undo a batch on endpoints that don't
  honour `If-Match` on `DELETE`, such as MinIO and R2. There, a batch that lost
  returned an error and left the keys it had created, and its record stayed under
  `.conf/txn/`, with `recover_stale` failing on it every time. `recover_stale` now
  clears what is stuck, those keys included. Such an endpoint can't check and
  delete in one step, so each key is read again and then deleted: whatever is
  written to it between those two requests, for instance by a retry of the same
  batch, is deleted instead.

- A key that the server rejects no longer leaves a transaction stuck. RustFS and
  MinIO take at most 255 bytes between slashes, less than a name can have here,
  and RustFS also turns down empty, `.` and `..` parts and some control characters.
  With such a key in the batch, `txn::run` failed but left the other keys it had
  created, `run_update` failed but left its record, and `recover_stale` and
  `recover_stale_updates` then failed on that record every time. Both sweeps now
  clear what is stuck. A `run` that fails because the server rejects a request
  undoes the batch at once instead of waiting for a sweep.

- `recover_stale_updates` no longer discards the value of a committed
  `run_update` that can't ever be written to its key: it is stored in
  `.conf/txn-update-aborted/<transaction id>-<n>.json` before the transaction is
  finished, and a warning in the log names that object. Nothing deletes it
  afterwards: read it with `s3db-inspect get` (with `get_json` if the bucket uses a
  `KeyRing`) and delete it once resolved. The `txn_update` module doc says what it
  holds. `key_rotation::reencrypt` covers it.
- `files` engine: a committed `run_update` of v0.7.1 or older no longer stays
  unfinished for good when it creates `a` where `a/b` is or was stored, or both of
  them. Its value is set aside as above and the transaction finished. A `SpooledBackend` built by
  hand may still hold that write and deliver it once the path is free: look at
  the key before resolving the object.
- `files` engine: a `run_update` with a key too close to the path limit to be written
  (see Backends) fails and writes nothing. It committed, left the other keys written
  and returned `Unfinished`, and no sweep could finish it.
- `files` engine: a `run_update` creating `a` while something else creates `a/b`,
  or the other way round, no longer commits a value it can't write, which stayed
  locked or was set aside. One of the two wins. A `run_update` that loses writes
  nothing and returns `applied: false`, or the error that names the other key;
  any other write that loses fails. That includes creating `a/b` while a
  transaction holds the lock of `a`: a lock left by a crash has to be released by
  `recover_stale_updates` first.

### Collections and maintenance

- `ReadSnapshot::open`: a lease that failed to be stored is no longer left in the spool. Once
  delivered it kept `gc::sweep` from pruning history until it expired, with nobody
  able to close it.
- One snapshot lease that can't be read (damaged, sealed under another key, or
  written by a newer release) no longer makes every `gc::sweep` with
  `history_max_age` fail. The sweep goes on, without pruning what that lease may
  protect, for the new `GcConfig::unreadable_lease_max_age`
  (`unreadable_lease_max_age_ms` in a config file, 24 hours by default), and prunes
  as usual afterwards. `GcReport::snapshot_leases_unreadable` and
  `snapshot_leases_unreadable_expired` count those leases, each also a warning in the
  log. No sweep deletes them. If you open snapshots for longer than 24 hours, set it
  to at least that long. A sweep still fails when the store doesn't answer.
- A snapshot's id, and so its lease's key, is now `<opened, ms>-<duration, ms>-<random>`:
  if the lease can't be read, only the versions it could need are held back. One of
  v0.7.1 or older doesn't say, so it holds back all of them, counting from the first
  sweep that can't read it, which that sweep records under
  `.conf/snapshots-unreadable/`. v0.7.x reads the new leases as before.
- `files` engine: a snapshot lease whose version counter (`.s3dbrev`) is damaged no
  longer makes every `gc::sweep` with `history_max_age` fail: it counts as one that
  can't be read. If the counter is missing the lease is honoured, where it was
  ignored and the versions it protects could be pruned. Reading any object with a
  damaged counter is now an `ErrorKind::Corrupt`.
- `files` engine: one object whose version counter (`.s3dbrev`) is damaged no longer
  stops the passes that go over many. `LocalBackend::repair_counters` repairs it.
  - `key_rotation::reencrypt` and `scan_key_usage` failed. They go on and have it in
    `unreadable`, so the report isn't complete and `forget_key` refuses.
  - `compat::check` failed, and with it `compat::apply`. A record like that is now an
    `Issue::UnreadableRecords`, and what it says still counts: an unfinished
    transaction blocks `apply`. What a step had to leave is in
    `ApplyReport::unmigrated`, and `Step::SettleDeletes` goes on with the other
    collections when the sweep of one fails.
  - `gc::sweep` with `history_max_age` stopped at such an entry. It keeps all the
    history of that one, prunes the rest and has it in `GcReport::unreadable`. The time of
    an archived version like that counts in `GcReport::history_times_unreadable`, and
    `Collection::forget_history_version` removes it.
  - A damaged tombstone no longer stops `migrate_entries`, nor a damaged archive time
    `migrate_history` if it isn't needed, nor the restore of a backup that has it. A
    damaged entry or archived version still does, and nothing is recorded as done.
- `files` engine: an object that lost its version counter (`.s3dbrev`), or whose
  creation was cut off before writing it, is no longer taken for one that isn't there.
  `Backend::get` gives it an etag, `unnumbered-` and a hash of its content, and it can
  be replaced and deleted under that; the next write gives it a number again. Creating
  over it is now a `Cas::Conflict`, where its value was lost. Before:
  - `forget_key` could drop the key it needed, and `backup_collection` left it out of a
    backup that said it was whole, creation times included.
  - `Collection::delete` answered `Purged` and left the entry there, and `gc::sweep`
    recorded a delete still owed for it as done. That delete is now left in doubt
    (`GcReport::tombstones_in_doubt`), also after a migration, and `reencrypt` skips
    the entry as `SkipReason::PendingDelete`: nothing tells whether it was for this
    version.
  - `Collection::restore` didn't find a tombstone like that.
  - An object of 0 bytes read as absent. It is now an `ErrorKind::Corrupt`.
  - The lock of a `run_update` didn't hold its key, whose place could be taken by a
    directory. One left by a crash now stays until `recover_stale_updates`, as on any
    other store.
- `files` engine: a damaged `.s3db-etag-floor.s3dbrev`, one file for the whole bucket,
  no longer makes every create and delete there fail, and `s3db-local-migrate` with
  them. The first create or delete makes it again, no lower than any version still
  stored, the clock and the time the file was written.
- `files` engine: with the clock set back, an object whose version counter was lost or
  damaged could get a version again that it had had, once replaced, deleted and created,
  or moved to `redb`, so whoever still held that etag wrote over a value it had not
  read. The next version now starts above the time its file was written, and those ahead
  of the clock are recorded for the whole bucket, which takes one more small write each
  until the clock catches up.
- `redb` engine: a directory of the `files` engine that lost all its version counters,
  as when it was copied without them, is refused like any other instead of opening as an
  empty bucket. It is told by the lock files or, without those either, by
  `.conf/encryption.json`.
- `s3db-local-migrate --dry-run` reads every object and fails if one can't be read, as
  with a damaged version counter. It said how many keys it would migrate, and the real
  run then stopped at the first of those. Both now name them all.
- `gc::sweep` and `Collection::retry_pending_purge` no longer record a delete still owed
  as done, with the entry left there, because the entry lost its version number and got
  another from `s3db-local-migrate`, or written by hand. With the `local`
  engines, an entry that holds what was deleted now leaves such a delete in doubt
  (`GcReport::tombstones_in_doubt`), unless it was created or written over since.
- `files` engine: an entry can be replaced and deleted again when the record of when its
  version was archived, left by a write that didn't land, has a damaged version counter.
  Every `put`, `update` and `delete` of it failed. The record is written again.
- `local` backends, both engines: an object whose version is a number that no clock gives
  (above 2^62, from a damaged or hand-written `.s3dbrev`) can be replaced, and gets one of
  the clock's again. With the highest there is, every write of it failed. Deleting one
  recorded its number for the whole bucket, where nothing could be created any more: a
  bucket left like that works again. `check_counters` and `repair_counters` have such a
  counter in `CounterReport::damaged`, and such a record in `floor`.
- `files` engine: an entry can be replaced and deleted when the record of its creation
  time has a damaged version counter, and when the copy of it that a write which didn't
  land had archived does. Every `put`, `update` and `delete` of it failed. The version then
  archived has no creation time, and that copy can be read once `repair_counters` is run.
- `files` engine: `gc::sweep` and `Collection::retry_pending_purge` finish an unconfirmed
  delete when the creation time of the entry, or the archived copy of what was deleted, has
  a damaged version counter. It stayed pending for as long as the damage did.
- `reindex`, on every kind of index: a damaged entry, or a damaged object in its place in
  the index, no longer leaves out the entries listed after it. They are indexed, and the
  damaged ones are in `ReindexReport::unreadable`.
- `MaintenanceScanner::run`: a damaged object in one collection, such as a tombstone, no
  longer keeps the collections after it from being swept and expired. It is in the report
  of its own.
- `RetryBackend` and the circuit breaker: an object that is stored and can't be read
  (`ErrorKind::Corrupt`) is no longer read five times over, which was enough to open the
  breaker and cut off every other read for 10 s.
- `Collection::list_all`, `find_all` and `MultiIndex::members_with` no longer leave
  out, without an error, an entry that `CachedBackend` or `RequestCache` remembers as
  absent, read before another process created it. A listed key that reads as
  missing is now read again from the store.
- A `delete` that isn't confirmed is no longer lost when `key_rotation::reencrypt`
  rewrites the entry just before the delete is recorded: the entry stayed, with
  its delete taken for done. Each delete reads the entry once more for this.
- `Collection::restore` during a `key_rotation::reencrypt` no longer answers `Ok`
  for an entry that the next `gc::sweep` deletes again. It now writes the entry
  also when it finds the deleted value already back in place.
- A `delete` that isn't confirmed is no longer lost when `key_rotation::reencrypt`
  is killed after rewriting the entry: `gc::sweep` recorded it as done and the entry
  stayed. The nonce of a rewritten object is now a keyed hash of its previous etag,
  its key and its contents instead of random, so the sweep recognises it. That
  doesn't change the stored format. The doc of `reencrypt` says what this reveals to
  whoever holds the key.
- `gc::sweep` and `Collection::retry_pending_purge` leave a delete pending, with a
  warning in the log, when the entry now there can't be opened with the keys they
  have. They recorded it as done, which it may not be.
- `migrate_entries`: a `delete` that isn't confirmed, from before the migration or
  during it, is no longer lost when its entry is rewritten: `gc::sweep` recorded it
  as done and the entry stayed. The sweep now finishes it, also if the migration
  was killed or given up with `abandon_migration`. Each rewritten
  entry costs one more read, and its nonce is computed as in `reencrypt`.
  `Collection::restore` also works on such an entry after the migration was killed.
- `migrate_entries`: a `delete` whose process died, or whose requests failed, right
  after recording it is no longer lost when the migration had already gone past its
  entry, nor when several migrations had. For that, each rewrite is now recorded: in
  the cursor (`InProgress::recent`, `PendingRewrite::old_sealed` and `new_sealed`, all
  new), which grows by up to 50 of them, and then in one more object per 50 entries, under
  `<prefix>/.rewrites/`. `gc::sweep` deletes those objects a day later, once no
  delete is pending, for one more list request per sweep. If you migrate a
  collection you never sweep, they stay: some 350 bytes per entry rewritten.
  `reencrypt` leaves such an entry for after the sweep, as `SkipReason::PendingDelete`.
- Nor is such a `delete` lost when `key_rotation::reencrypt` rewrote the entry as well,
  before or after a migration, or twice. For that, `reencrypt` records what it rewrites,
  except what can't be an entry: one more object per 50, under `.conf/reencrypted/`,
  some 350 bytes per entry. It holds up to 50 entries in memory at once. The first run
  or `gc::sweep` more than a day later deletes them, unless a pending delete may need
  them. For that, a sweep that finds such records lists the whole bucket and reads its
  tombstones, once a day at most.
- `gc::sweep` no longer records a `delete` as done when nothing tells whether the entry
  there is the deleted one, rewritten, or a value somebody wrote since. It leaves the
  entry and the delete as they are, counts it in the new
  `GcReport::tombstones_in_doubt` and warns in the log. Three cases:
  - A `reencrypt` of v0.7.1 or older rewrote the entry and was killed. It recorded
    nothing, so the entry looks the same as an equal value written later.
  - The process of the delete was stopped for more than a day, recorded it and died,
    and meanwhile the entry was rewritten more than once and the records of that were
    pruned. Up to when they were is now noted in `pruned.json` next to them. While they
    are there, a delete stopped for that long is finished.
  - A `reencrypt` was stopped for more than a day between recording a rewrite and making
    it, and died before it recorded it again, which it does as soon as it goes on. The
    entry was rewritten again later, and the first record was pruned in the meantime. While
    it is there, the delete is finished.

  To settle one, delete the entry again, or call `Collection::restore` if it still holds
  the deleted value.

- `gc::sweep` counts in `GcReport::tombstones_forgotten` only the tombstones it
  removed. It also counted those whose delete was refused, as on a store without
  conditional deletes. The refused ones are now
  in `tombstones_forget_failed`, with a warning in the log, and don't stop the sweep.
  Those that a later delete of the name left behind count apart, in
  `tombstones_replaced`.
- Of several sweeps that finish an unconfirmed delete at the same time, only one counts
  it in `GcReport::tombstones_retried` and `tombstones_purged_now`. All of them did.
- Of several sweeps, or several `Collection::forget_tombstone`, at one tombstone at the
  same time, only the one that removes it counts it or answers `true`. On a store without
  conditional deletes (R2, MinIO) the tombstone says who is removing it, which takes one
  more write for each one removed. If that call fails or dies halfway, whoever comes next
  removes the tombstone, and doesn't count it or answer `true` for it.
- Of several `expire_due` at the same time, only one counts an entry in
  `ExpiryReport::expired`, on every store. All of them could. None does if the name is
  given another deadline, or its deadline is cancelled, just as the sweep finishes. Of a
  due marker dropped by one of them, the others no longer count it in `stale_markers`,
  nor does a sweep that failed to drop it. On a store without conditional deletes (R2,
  MinIO) more than one still may.
- Of several `gc::sweep` that prune an archived version at the same time, only one counts
  it in `GcReport::history_versions_pruned`. On a store without conditional deletes (R2,
  MinIO) the record of when the version was archived says which sweep is removing it, in
  the new optional field `removed_by`, which takes one more write for each version pruned.
  Older releases ignore the field. If that sweep dies before it returns, no other counts
  the version.
- `gc::sweep` also counts there a version that was gone already when it removes the record
  of when it was archived, as an interrupted sweep or `Collection::forget_history_version`
  may leave it. That version was in no count. If its record is at both of the keys that it
  can have, both go in one sweep.
- `gc::sweep` no longer dates a version that another sweep has pruned since it was listed.
  It wrote a record for it and counted it in `GcReport::history_versions_dated`, and on a
  store without conditional deletes that record stayed for good, with a warning in every
  sweep. Each version without a record costs two more reads, once.
- Old tombstones are removed on stores without conditional deletes too (R2, MinIO), by
  `gc::sweep` and `Collection::forget_tombstone`. Every delete of a name wrote the same
  key there, so none could be removed safely, and each stayed for good with a warning in
  every sweep.
- `Collection::restore` returns an error if the tombstone is still there afterwards. It
  ignored a refused delete, which on those stores left every restored entry recorded as
  deleted. The entry is back all the same, and calling it again removes the tombstone.
- `Collection::delete_without_archive` works on an entry whose name is too long to have
  `.json` after it, as in a collection with a suffix like `/.conf/config.json` on the
  `files` engine.
- So does everything else on such an entry (242 bytes or more in the last part of the
  name): `delete`, overwriting it with `put` or `update`, `created_at`, `ReadSnapshot::get`
  and restoring a backup over it failed, because the time it was created had no key that
  fits. Where the store refuses `<prefix>/.created/<name>.json`, that time is now at
  `<prefix>/.created/.by-hash/<SHA-256 of the name>.json`, with the name in it; everywhere
  else it stays where it was. A name with
  more than 100 bytes after its last `/` and no recorded time costs one more read, and
  creating an entry with one up to two. Older releases don't read the new key: to them
  such an entry has no creation time.
- `ttl::set_expiry`, `set_ttl`, `clear_expiry` and `expiry_of` work on those names too,
  which they refused. Where the store refuses the usual key, the deadline is at
  `<prefix>/.expiry-at/.by-hash/<SHA-256 of the name>.json`, with the name in it. Older
  releases don't see it. With more than 100 bytes after the last `/`, looking for a
  deadline that isn't there costs one more read. If a due
  marker is damaged and so is that deadline, nothing tells whose it is:
  `ExpiryFailure::name` is then the key of the marker. In a bucket moved from such a store,
  setting a deadline while another call clears it and sets it again doesn't leave one at
  each key.
- On the `files` engine, a name of 237 to 241 bytes and the same one with `.json` after it
  can both have a creation time and a deadline, whichever is created first.
- So can `a` and `a.json/b` there, in a collection with a suffix like `/.conf/config.json`.
  The second one created had no creation time, without an error, and `ttl::set_expiry`
  failed on it. Its records are now at the same `.by-hash/` keys as those of a name that is
  too long, and older releases don't read them. The `redb` engine finds them after
  `s3db-local-migrate`. S3 and R2 are not asked twice for a name because of this, so in a
  bucket copied to them from a `files` directory such an entry has no creation time and
  doesn't expire until `compat::apply` with `Step::MoveTimes` has run on the copy, see
  Compatibility with older releases. An entry created before this release still has no
  creation time.
- The `files` engine answers `ErrorKind::Refused` to a write at a key that is a directory
  of others, or below one that is stored. It was `ErrorKind::Other`, which
  `ResilientBackend` retried and `SpooledBackend` queued for good.
- Of two deletes of different values of a name that ran at once and both died before
  recording theirs as done, `restore` brings back the later value and `gc::sweep` keeps
  its tombstone, by when each delete last found its value there. If the clocks of the two
  machines disagree by more than the time between those moments, it may still be the
  other one; both values stay in the history.
- `compat::apply` moving the tombstone of a name while `Collection::restore`,
  `forget_tombstone` or a backup restore removes it no longer leaves a copy, which called
  the entry deleted. Those calls take one more read for a tombstone of v0.7.1 or older.
  Nor does it if the move dies halfway: the copy counts for nothing until it has been
  checked, and the next `gc::sweep` removes one left behind. Moving a tombstone takes three
  writes.
- Of several `Collection::forget_tombstone` at a tombstone that `compat::apply` is moving,
  only one answers `true`. Two could, each for one of the two objects there are meanwhile.
  It takes two more reads for a tombstone of v0.7.1 or older. On a store without
  conditional deletes (R2, MinIO), one that a call had begun to remove when it died is
  removed by `compat::apply`, not moved.
- `gc::sweep` counts once a tombstone that `compat::apply` is moving, in
  `tombstones_forgotten` or `tombstones_replaced`: the next sweep found its copy and
  counted it again. One whose move died goes when it is old enough. Each one of v0.7.1 or
  older that a sweep removes takes two more reads.
- `Collection::list_tombstones` says in its error the name of the deleted entry whose
  tombstone can't be read, and not only its key, which has a hash of it. When there is
  such a tombstone it lists the creation times for that, and the history if needed.
- Requests: `delete` lists the tombstones of the name where it read one, and sends one
  more request if there were any. `restore`, `forget_tombstone` and
  `retry_pending_purge` need one read and one listing more. So does each archived version that a sweep prunes, and
  each entry that a backup is restored over; a migration needs one listing more per
  entry it rewrites. `gc::sweep` and `list_tombstones` cost the same as before.

- `gc::sweep` and `Collection::forget_history_version`: an archived version whose delete
  fails keeps the record of when it was archived, so the next sweep tries again. That
  record was removed anyway, and without it no sweep ever pruned the version. The sweep
  counts it in `GcReport::history_versions_prune_failed`, with a warning in the log, and
  no longer in `history_versions_pruned`. Each version pruned costs one more list
  request.

- `gc::sweep` with `history_max_age` set prunes the archived versions that have no
  record of when they were archived, left so by the failure above or by a lost reply,
  which no sweep ever removed. The first sweep that finds one writes down when, counts
  it in `GcReport::history_versions_dated`, and the version is pruned once
  `history_max_age` has passed since then. `version_timestamp` still answers `None` for
  it and a `ReadSnapshot` still passes over it. If that can't be written, it is counted
  in `history_versions_date_failed`, with a warning in the log, and the next sweep tries
  again. It costs one write per such version, once. Stop the sweeps of older versions
  first: they would prune at once what this one has just dated.
- `gc::sweep` with `history_max_age` set also deletes the record of when a version was
  archived if the version itself is gone and the record is older than that. It takes
  three reads and a conditional delete for each one. On a store without conditional
  deletes (R2, MinIO) it uses a plain one, since nobody writes the time of a version
  that is gone again. The exception there is a time that a sweep wrote for a version
  that had none: restoring a backup may replace it at that moment, so it stays, with a
  warning in the log.
- `gc::sweep` and `Collection::forget_history_version`: an archived version that a
  backup restore brings back while it is being removed keeps the record of when it was
  archived. The restore found that record still there and counted on it, and then it was
  deleted. It is now deleted conditionally, and put back if the version is there again.
  On a store without conditional deletes (R2, MinIO) `gc::sweep` leaves a time that a
  sweep wrote for a version that had none, as above. Each version removed costs one
  more read, and `forget_history_version` three.
- `Collection::forget_history_version` on a store without conditional deletes (R2,
  MinIO): a backup restore that brings the version back at that moment no longer loses
  the version's time to one that a sweep had written for want of any. The version is
  now looked for once more right before deleting the time, which costs one more read
  there. Only a restore of the whole version while that one delete is on its way can
  still leave it with the sweep's.

- An archived version whose key only just fits in the store is dated and pruned like
  any other. The key of the record of when it was archived is five bytes longer, and
  where the store refused it (paths over 4095 bytes on the `files` engine, keys over
  1024 on S3) `gc::sweep` with `history_max_age` set failed at that version, and a
  `ReadSnapshot` too. That record now goes to
  `<prefix>/.history/<name>/<version>.time` there, which is no longer than the
  version's own key. Everywhere else it stays at `<version>.meta.json`, and what is
  stored doesn't change. Looking for the time of a version that has none costs one more
  read. Versions already left without a time are dated by the next sweep. Older
  releases don't read the new key: to them such a version has no time. If a version
  has a record at both keys, as after moving a bucket, the usual one counts unless it
  is damaged and the other can be read.
- A backup no longer fails because its longer keys leave no room for those records.
- A damaged record of when a version was archived goes with its version when that one is
  pruned by the other record it has, at `<version>.time`. It stayed for good, counted by
  every `gc::sweep` in `GcReport::history_times_unreadable`.
  `Collection::forget_history_version` removes both records too.

- `gc::sweep` with `history_max_age` set no longer stops with an error at a record of
  when a version was archived that can't be read: damaged, sealed under another key or
  written by a newer version. One was enough for no history after it to be pruned
  again, and one whose version is gone was left without a word. The sweep goes on,
  keeps the record and its version as they are and logs a warning. The new
  `GcReport::history_times_unreadable` counts the damaged ones and those under another
  key: `Collection::forget_history_version` removes both record and version, if you
  decide to. `GcReport::history_times_newer_format` counts those of a newer version:
  leave them, and sweep with that version.
- A record like that no longer fails the reads that go by it:
  - `Collection::version_timestamp` answers `None`, with a warning in the log.
  - `ReadSnapshot::get` passes over a version whose record is damaged or under another
    key, with a warning, as over one without any. If that was the version the snapshot
    wanted, a newer value comes back. A record of a newer version is still an error,
    now `ErrorKind::Config`, since that version can read it.
  - `migrate_entries` and `key_rotation::reencrypt` no longer fail when they carry over
    an unconfirmed delete whose record is damaged. One of a newer version still stops
    them.
  - `migrate_history` after a migration that had no history pass still refuses, since
    nothing tells the shape of that version. The error now says which history pass to
    run first, which gets past it.
- What fails because a newer version wrote one of this crate's own records is
  `ErrorKind::Config` everywhere, instead of `ErrorKind::Corrupt` or
  `ErrorKind::Other`: nothing is damaged, and that version reads it. It now covers
  deadlines, creation times, blob manifests, migration state, leases, transaction
  records and locks, shard epochs, the index hash secret and LSM manifests.

- `Collection::retry_pending_purge` no longer answers `true`, nor `gc::sweep` counts
  the delete in `tombstones_purged_now`, when a `restore` or a new `delete` changed
  the tombstone before the purge was recorded.
- A delete that a store without conditional deletes (R2, MinIO) refused is settled
  once the entry it was for is gone or has been replaced. `gc::sweep` retried it on
  every run, with a warning each time, `Collection::retry_pending_purge` kept
  answering `false`, and the tombstone was never removed.

- `gc::sweep` no longer prunes a version that is replaced while it runs, if an
  earlier attempt to replace it had failed longer than `history_max_age` ago. A
  `ReadSnapshot` opened in between lost it and answered with the newer value.
- TTL: an entry whose delete the store refuses, as every one is on an endpoint
  without conditional deletes (expect it on R2), or that other writers kept
  changing, no longer stays claimed by the sweep. `set_expiry` refused it from then
  on, and one rewritten meanwhile lost its deadline and never expired. It now gets
  its deadline back, also if an older version left it claimed, and every sweep
  tries again. A soft expiry no longer leaves the refused delete pending, which
  `gc::sweep` could finish after the deadline had been moved.
- TTL: `clear_expiry` works on a store without conditional deletes (R2, MinIO),
  where it always failed, and so does restoring an entry that had no deadline in
  the backup over one that has. An entry is never deleted by a sweep after its
  expiry was cancelled, and a `set_expiry` of the same name at that very moment is
  never lost. For that, the record of the deadline
  (`<prefix>/.expiry-at/<name>.json`) stays there, saying that there is none, until
  the name is given a deadline again.
- TTL: restoring a backup over a deadline that can't be read works on a store
  without conditional deletes (R2, MinIO). The restore failed there, and so did
  every attempt to finish it.
- TTL: on a store without conditional deletes, `expire_due` removes the due markers
  (`<prefix>/.expiry/`) of deadlines that were replaced or cancelled. They were never
  removed, and every sweep counted them again in `ExpiryReport::stale_markers`. Now
  `set_expiry` and `clear_expiry` drop the marker of the deadline they replace, and the
  first sweep after its deadline clears one left by an older version.
- TTL: an entry with a deadline always expires, also if a sweep died while somebody was
  setting that same deadline, already past. On a store without conditional deletes (R2,
  MinIO), one cut between two of its requests took the new marker with the old one, and
  the entry stayed until the deadline was set again. `set_expiry` sends at least two
  requests fewer. If it is cut halfway, or `clear_expiry` is, and a sweep has to clean up
  its marker, the name keeps a small object under `<prefix>/.expiry-at/` from then on, on
  every store.
- TTL: a deadline of "never" (`set_ttl` with `Duration::MAX`) has no due marker any more.
  No sweep ever got to it, so on a store without conditional deletes it stayed for good
  once the deadline was replaced. The next `expire_due` clears those that are there. It
  costs one more listing per sweep only in a collection with over 500 pending deadlines.
- `reencrypt` no longer skips an entry that never expires as `SkipReason::ExpiryClaimed`.
  One whose deadline an older version stored needs an `expire_due` first.
- TTL: on a store without conditional deletes, `expire_due` finishes with a due name
  whose entry is already gone. It reported the name in `ExpiryReport::failures` on
  every sweep, also after an entry had been created again under it. As with
  `clear_expiry`, a small object stays there for each name that expired, until it is
  given a deadline again.
- TTL: `expiry_of` goes on answering the entry's deadline while a sweep is deleting
  it. It used to be a time millions of years ahead, which made the entry look valid.
  If the sweep was one of v0.7.1 or older it is `UNIX_EPOCH`, since those don't store
  which deadline it was. It is `None` once that entry is gone, also for one written
  since under the same name.
- TTL: a due name whose entry was already gone counts in
  `ExpiryReport::stale_markers`, as documented, and no longer in `expired`.
- TTL: an entry that couldn't be expired gets back the deadline it had. It could get
  an earlier one that had been replaced, if the marker of that one was still there.

### LSM tables

- A local log that v0.4.0 or older left unflushed is refused (`ErrorKind::Corrupt`) and
  left as it is. Those releases wrote it in the clear, and later ones could take a small one
  for a write cut short: the table opened without its rows and the next write removed them.
  Flush the table with the old release before upgrading.
- `WriterLease::acquire` and `WriterLease::current`, and so `Table::lease_holder`,
  read the lease from the store instead of a cache. A cache holding an older
  record could refuse a lease that was free or report an earlier holder, at the
  cost of one uncached read each.
- Deleting `{root}/WRITER-LEASE.json` by hand no longer starts the writer
  generations over. A writer replaced afterwards could go on without noticing and
  put its older rows over newer ones, in a flush or when its log was opened again.
  `LeaseRecord::generation` is now the time of the acquisition in milliseconds, or
  one more than the last if that isn't later. Tables of v0.7.x go on from there.
  Better not delete it at all: an expired lease is taken over anyway.
- `Table::open`, `WriterLease::acquire` and the renewal of an expired lease no longer
  fail with a `Conflict`, or give the lease up for lost, when all that changed it
  meanwhile was `key_rotation::reencrypt` sealing it again. The stored lease has a
  new field for it, a random id per acquisition, which v0.7.x ignores.
- A log with a record that the table's key can't open fails `Table::open` with
  `ErrorKind::Corrupt` instead of `Other`.
- A log that `Table::open` refuses keeps an incomplete record at its end, instead of
  losing it before the refusal.
- `SecondaryLsmIndex` takes secondary keys that contain a `0x00`, which it refused, so
  the big-endian bytes of an integer can be one. Lookups and the order of scans work
  as for any other key.
  - Existing indexes need no migration: only entries with such a key are stored in a
    new form, escaped, and the old form is read and written as before.
  - v0.7.x can't read the new form. Its `scan` fails if there is such an entry in the
    range, and its `lookup` of other keys works. Upgrade the readers before writing the
    first one.
  - In those entries each `0x00` and `0x01`, of either key, counts twice for the 4 KiB
    limit.
  - Give `scan` both bounds when they are big-endian integers: without an end it may
    read the whole index.
- `SecondaryLsmIndex::scan` compares a bound that contains a `0x00` with the secondary
  keys only, as documented. It compared the rest of the bound with the primary keys.

### Error kinds

- `recover_stale_updates` giving up on a committed write because its key keeps
  changing is `ErrorKind::Conflict`: call it again. `run_update` itself reports
  such a transaction as `UpdateState::Unfinished`.
- A value nested too deeply is `ErrorKind::InvalidInput` when it is written and
  `ErrorKind::Corrupt` when a stored one is read, instead of `ErrorKind::Other`.
- Migrations: a `.schema.json` that opens but has the wrong shape, and an entry
  that can't be opened or decoded as `Old`, are `ErrorKind::Corrupt`.
  `migrate_history` refusing to run out of order (before `migrate_entries`, after a
  later version, or over older archives) is `ErrorKind::InvalidInput`, and a cursor
  of s3db 0.6.3 or older that can't be resumed is `ErrorKind::Conflict`.
- `get_json` of one of this crate's own records (`Tombstone`, `BackupManifest`...) that
  a newer version wrote is `ErrorKind::Config`, as in the rest of the crate. It was
  `ErrorKind::Corrupt`, as if it were damaged.
- A read through an expired `ReadSnapshot` is `ErrorKind::Conflict`.
- `key_rotation::forget_key` refusing to drop the active key is
  `ErrorKind::InvalidInput`. It is `ErrorKind::Conflict` while objects or queued
  writes still need the key, and `forget_key` and `forget_key_unchecked` are too when
  the config kept changing.
- Giving up on a record that kept changing is `ErrorKind::Conflict`: the index
  hash secret (`IndexHasher::get_or_create` and the rehash calls), the time of an
  archived version, the shard layout of a `ShardedIndex` and a `copy_to_hashed`
  racing a writer. So is an etag whose history can't take another value.
  `WriterLease::renew` doing so while nobody took the lease is
  `ErrorKind::Unconfirmed`, so that `Conflict` still means the lease is lost.
- What a call, handle or backend can't do is `ErrorKind::InvalidInput`:
  `put_with_index` and `resolve_range` on a backend without the capability,
  `copy_to_hashed` between the wrong segments, growing a `ShardedIndex` past its
  ceiling, a `WriterLease` of another table, an unknown `compat::Step` and a
  `get_range` that overflows. Index hashing on an unencrypted bucket and a
  `TableLocation` naming no registered backend are `ErrorKind::Config`, and
  `bulk_load_with_etags` into a table that has rows is `ErrorKind::Conflict`.
- The index hash secret: missing is `ErrorKind::NotFound`, one of the wrong
  shape `ErrorKind::Corrupt`, and a handle a rehash has left behind
  `ErrorKind::Conflict`.
- Stored data that doesn't open or make sense is `ErrorKind::Corrupt` also where
  it was `ErrorKind::Other`: entries and archives a write, delete or restore has to
  read, tombstones, index entries, blob parts, what a backup lists, and rows of a
  typed table. `Collection::restore` with nothing to restore is
  `ErrorKind::NotFound`, and typed reads of a table without a schema, or a row that
  isn't one, are `ErrorKind::InvalidInput`.
- LSM tables: an SSTable, manifest or log that is damaged or older than it should
  be is `ErrorKind::Corrupt`, and a log that another writer has published over is
  `ErrorKind::Conflict`. Typed writes of bytes that are no row, and typed calls
  without a schema, are `ErrorKind::InvalidInput`.
- Encryption config: a damaged one is `ErrorKind::Corrupt`. `change_passphrase`,
  `rotate` and `migrate_unwrapped_meta` on a bucket never bootstrapped, and a
  retired key with no passphrase supplied, are `ErrorKind::Config`.
- A backup that isn't there to restore, and `abandon_restore` with nothing
  unfinished, are `ErrorKind::NotFound`. `set_expiry` with a deadline before 1970 is
  `ErrorKind::InvalidInput`, and an S3 upload the endpoint acknowledged but didn't
  store whole is `ErrorKind::Unconfirmed`.
- A value whose `Serialize` fails is `ErrorKind::InvalidInput`.
- Opening a local directory with the engine it doesn't belong to is
  `ErrorKind::Config`: the setting is what has to change. `is_permanent` still says
  `true`.
- A row already logged or stored that the table's schema can't take is
  `ErrorKind::Corrupt` for `flush` and the typed reads, also when it decodes and
  only its columns differ, instead of `ErrorKind::InvalidInput`.

### New APIs

- `LocalBackend::repair_counters` (and `FilesBackend`'s), `files` engine: gives a new
  version, one that no etag from before has, to every object whose version counter
  (`.s3dbrev`) is damaged or missing, and repairs `.s3db-etag-floor.s3dbrev`. It changes
  no object, can run while others use the bucket, and never runs by itself. The
  `CounterReport` it returns says what was repaired and which keys failed;
  `check_counters` returns the same without changing anything. In the shell,
  `s3db-inspect --local <dir> repair-counters`, with `--apply` to repair.
- `Table::read_log(&config)` returns the rows in a table's local log without opening
  the table or changing the log. It is how to get back what a writer acknowledged and
  can't publish any more because another one opened the table. The `LogContents` it
  returns has the last write of each key, deletes included, in `unreadable_bytes`
  how much of the end of the log is not a whole record, and in `missing_records` how
  many acknowledged writes are gone from it. A log damaged before its end,
  or from another table or key, is an `ErrorKind::Corrupt`. Compare the rows with the
  table's before writing them again: nothing tells which are newer. Read the log
  before `forget_key` drops the key it was written under.
- `Table::salvage_log(&config)` returns the rows around the damage in a log that
  `Table::open` and `Table::read_log` refuse, and a `LogGap` for every place where
  something is missing: the file, the bytes, and how many acknowledged writes were
  there if the log says. It changes nothing in the log. A write lost in a gap may
  have replaced or deleted any of the rows returned.
- `S3Params::allow_unconditional_delete` and `R2Params::allow_unconditional_delete`
  (`allow_unconditional_delete = true` in a config file, or
  `with_allow_unconditional_delete`), off by default, let entries and blobs be deleted
  on an endpoint that ignores `If-Match` on `DELETE` (R2, MinIO), which has been an
  error since v0.7.0. The object is looked at again and then deleted with a plain
  request. **A write that lands between those two requests is lost without an error**,
  and can't be restored: don't set it if others may write to a name while it is being
  deleted or expires.
  - It covers `Collection::delete`, `delete_without_archive`, `retry_pending_purge`,
    `Blob::delete`, `expire_due`, and `gc::sweep` when it finishes a delete, including
    those that failed before it was set. Rebalancing a `ShardedIndex` and direct
    calls to `Backend::delete_cas` still fail there.
  - Where the endpoint honours the condition, the conditional delete is still used.
- The REST browser answers 400, 404, 409 or 503 when the class of a failure
  (`ErrorKind`) says so, instead of 500 for every one. The body stays a fixed
  text that names nothing stored.
- `GcConfig`, `ExpiryConfig`, `ResilienceConfig`, `CircuitBreakerConfig`,
  `CacheConfig` and `LsmMaintenanceConfig` have a `with_<field>` setter for each
  field: `GcConfig::default().with_history_max_age(Some(age))`.
- `snapshot::forget_unreadable_leases` deletes the snapshot leases that can't be read
  and protect nothing any more, which every `gc::sweep` counts in
  `GcReport::snapshot_leases_unreadable_expired` with a warning for each. It never
  deletes one that can be read, or whose snapshot may still be open. Call it with
  every key the bucket has: a lease of v0.7.1 or older that only lacks its key looks
  like a damaged one.
- `Collection::update_existing` changes an entry only if it is there: `None` if it isn't,
  or if it is deleted meanwhile. `Collection::update` creates it from the default, and so
  brings back, nearly blank, one that somebody has just deleted.
- `error::is_undecodable(&error)`: whether a read failed only because the object, which was
  opened, isn't a value of the type asked for. It tells a damaged value, which a listing
  can leave out and count, from one that can't be decrypted, as none can under the wrong
  key. Both are `ErrorKind::Corrupt`. Use it instead of looking for
  `rmp_serde::decode::Error` in the chain, which takes the same `rmp-serde` as s3db's.
- `Collection::get_many` reads many names at once and answers for each in its place, with
  its etag or its own error, where `list_all` fails for one damaged entry.
- `get_json_uncached` is public: `get_json` answered by the store, not by a cache.
- `object_exists(backend, key)`: whether something is stored at a key, asked with a
  listing, so without reading the object and never answered by a cache.
- `Collection::forget_deleted_history` removes the archived versions of every entry that
  isn't there any more. `Collection::delete` archives what it deletes, also in a
  collection `without_history`: call it after deleting a secret, which otherwise stays in
  the bucket. The entries it goes over can't be restored afterwards.
  `Collection::list_deleted_names` says which they are.
- `DeleteOutcome::ensure_complete` makes a delete that the backend didn't confirm an
  `ErrorKind::Unconfirmed`: `delete_object(backend, key).await?.ensure_complete()?`.
- `cas_backoff(attempt)` waits as `Collection::update` does between tries, for a
  compare-and-swap loop of your own.
- `s3db::Entity`, the trait `#[derive(Entity)]` implements, for code generic over
  entities. `Entity::entity_key` is the `#[entity(key)]` field.
- `SecondaryIndex::release_if_held_by`: releases a value only while it points at
  the given holder.
- `SecondaryIndex::confirm_claim`: settles a claim once the entry it points to is written.
  Until then `claim_self_healing` of somebody else may take it for a stale one: this says
  so with `false`, and stops whoever is about to.
- `SecondaryIndex::release_if_unused`: `release_if_held_by` that first asks whether the
  holder still has a use for the value, without taking away a claim that is confirmed
  meanwhile.
- `s3db-crypto`: `Cipher::reseal_version` and `Cipher::is_reseal_of_version`.
- `s3db::ErrorKind` and `ErrorKind::of(&error)`: the class of an error, read from
  anywhere in its chain, so a caller no longer matches on the message. The
  classes are `InvalidInput` (a name, key or argument that isn't accepted),
  `Config` (wrong passphrase, bucket never initialized or not the pinned one,
  data from a newer version), `NotFound`, `Conflict` (a lease held or lost, a
  migration, backup or restore already running, a backup id taken, a value that
  kept changing), `Refused` (the store will never take it), `Unconfirmed` (the
  store didn't answer or confirm, or the circuit breaker is open), `Corrupt`
  (stored data that doesn't authenticate or decode) and `Other` for what isn't
  classified, which includes most errors from below the crate. The enum is
  `#[non_exhaustive]`. Return types are unchanged (`anyhow::Error`), and so are
  the messages. A lost race on one conditional write is still `Cas::Conflict`,
  not an error.
- `backend::is_permanent` and `backend::permanent` are public. A `Backend`
  written outside the crate marks with `permanent` the errors no retry can fix,
  which `RetryBackend`, the circuit breaker and `SpooledBackend` otherwise treat
  as transient; `ErrorKind::tag` gives its errors a class.

### Indexes

- `ShardedIndex::begin_rebalance`, and `maybe_rebalance` once a shard is over the
  threshold, fail with `ErrorKind::Refused` on a store without conditional deletes
  (R2, MinIO) and change nothing. The rebalance they started there could never be
  completed, and every claim and miss looked in both layouts from then on. Each
  start makes one more request. A rebalance already in flight there stays so, with
  every entry reachable.
- `Segment::Hashed(IndexHasher)` names index entries by a keyed hash of their
  value (HMAC-SHA256), so that a listing of the bucket no longer shows the indexed
  values, nor their lengths but in blocks of 256 bytes. It works on
  `SecondaryIndex`, `MultiIndex` and `ShardedIndex`, whose shards then come from
  the hash too, and with `#[entity(index(segment = "hashed"))]`, whose methods
  take the hasher after the cipher. The entries live in `<root>/<kind>/.h1/`. The
  default stays `Raw`. Still visible: equal values within one index, how many
  values and members there are, member and entry names. `resolve_range` refuses a
  hashed index.
- Each hashed entry holds the value it is of, sealed with what was stored for it,
  so that a new hash secret can name it again. `index_hash::HashedEntry::parse`
  reads the two apart from an opened entry; `get_json` at the entry's key goes on
  giving what was stored. The value has the limit of an object of its own and
  takes nothing from the payload's. Entries without it, from a build of this
  version before it or written directly at the index's `key`, answer like any
  other, and `reindex`, `copy_to_hashed` or writing them again through the index
  adds it. `compat::check` with `sealed_formats` reports them
  (`Issue::HashedWithoutValue`).
- `SecondaryIndex::claim_op` and `put_op`, and `MultiIndex::add_op` and `put_op`,
  make the operation of a transaction that writes an entry of the index, with its
  value if it is hashed. `#[derive(Entity)]` uses them.
- `IndexHasher::get_or_create` makes the bucket's secret, sealed under the data
  key at `.conf/index-hash.json` (`INDEX_HASH_KEY`); `IndexHasher::open` reads
  it and never creates one. An unencrypted bucket can't have one. A passphrase
  change leaves it alone and `reencrypt` moves it to the new key after a
  rotation. If the secret is missing and the bucket has hashed entries,
  `get_or_create` fails with `ErrorKind::NotFound` and creates nothing: a new
  secret would find none of them, and a unique value could be claimed twice. To
  know that, it lists the bucket once before creating it.
- `SecondaryIndex::copy_to_hashed` and `MultiIndex::copy_to_hashed` copy the
  entries of an existing index to their hashed names, and `clear_unhashed` (also
  on `ShardedIndex`) deletes the old entries afterwards. Both are safe to run
  again after an interruption. The copy takes a value the index is known to have,
  and is refused with nothing written unless its entry is found under the name the
  segment given makes: with the wrong segment, or a mistyped root or kind, it
  would end without any error and find none of the values. Copying from
  `Segment::Raw` is also refused when every entry has a name that
  `Segment::Base64` could have given.
- `clear_unhashed` takes the segment the old entries were made with and a known
  value too. It fails with `InvalidInput`, with nothing deleted, unless the hashed
  index has that value, and then deletes only the entries the hashed index has
  with the same stored for them. The rest stay, listed in its
  `UnhashedClearReport` as `missing`, `conflicts` or `skipped`. The entries of a
  replaced secret are compared by the value they hold, and those without it are
  deleted only when the new index has as many that hold the same. An old entry
  written again while this runs isn't deleted with what it holds now, except on a
  store without conditional deletes (R2, MinIO) if that happens right before its
  delete. It makes one delete request per entry. In a `SecondaryIndex` under
  `Segment::Raw`, an entry whose name is also valid base64 (a UUID, for one) may
  be of a typed key that was copied as a text: it stays, in `skipped`, unless the
  hashed index has it as both. An index that mixes texts and typed keys gets there
  with two copies, one from each segment. One that never had typed keys is cleared
  with `SecondaryIndex::clear_unhashed_untyped`, which takes the caller's word for
  it and deletes those entries like the rest. The entries of a rehash that begins
  while it runs are never deleted, completed or not: they count as `unconfirmed`.
  Those of a secret the bucket has no record of, as after putting back an older
  `.conf/index-hash.json`, are `skipped`.
- `IndexHasher::begin_rehash`, `complete_rehash`, `abandon_rehash` and
  `rehash_pending` replace the secret, for after a data key leaked. `rehash`, on
  `SecondaryIndex`, `MultiIndex` and `ShardedIndex`, moves the entries: it names
  each again under the new secret from the value it holds, in a directory of their
  own (`.h1-2/`), while the old ones go on answering, and `clear_unhashed` deletes
  those at the end. The application has nothing to claim again, but for the
  entries without their value, which the `RehashReport` lists in `without_value`
  and leaves where they are. A `rehash` with a hasher that isn't the one of the
  rehash under way fails with `ErrorKind::Conflict`, and so does that of a
  `ShardedIndex` that is being rebalanced. `complete_rehash` takes the hasher that
  `begin_rehash` returned, and fails with `ErrorKind::Conflict`, changing nothing,
  if the rehash under way is another one. `abandon_rehash` takes it too, and fails
  the same way if that rehash was completed or another one is under way.
  `IndexHasher::ensure_current` tells a hasher that was replaced. `copy_to_hashed` and `reindex` refuse one, with
  `ErrorKind::Conflict` too, unless it is the bucket's or the one of the rehash
  under way: no lookup would find what they wrote. `begin_rehash` lists the bucket
  once, so as not to share a directory with the entries of a secret that was lost
  by putting back an older `.conf/index-hash.json`.

### Compatibility with older releases

- New module `s3db::compat`, for buckets that older releases wrote to, any of them back to v0.1.0:
  - `compat::check` reads a bucket, writes nothing, and reports which releases wrote each kind of record and
    object (`Detection`, also for a bucket several releases wrote to) and what that asks for (`Finding`, each a
    `Blocker`, an `Action`, `Optional` or `Info`). Without a cipher it reports what needs no key.
  - A migration that v0.6.3 or older left with its cursor is `Issue::LegacyUnfinishedMigration`, a blocker: this
    release finishes it only if no entry is left after the cursor, and refuses otherwise.
  - `compat::apply` runs the steps chosen, most of them operations the crate already had: `RecoverTransactions`,
    `RecoverUpdates`, `SettleDeletes`, `MoveTombstones`, `MoveTimes`, `ResealOlderFormats`, `RemoveWalRecords` and `HashIndexes`. It rewrites nothing while a
    transaction, a migration or a restore is unfinished, deletes only with `allow_delete`, lists what it couldn't
    bring up to date, and is resumed by running it again.
  - `MoveTombstones` gives a key of its own to each tombstone of v0.7.1 and older, which `check` reports as
    `Issue::SharedTombstones`.
  - `MoveTimes` (`move-times`) is for copying a bucket of the `files` engine to S3, R2 or another store. That engine
    has the creation time and the deadline of one of two names such as `a` and `a.json/b` at a hashed key, where only
    the local engines look: in the copy that entry had neither, and never expired. The step moves them to their usual
    keys. Run it on the copy before anything uses it, or on the source, where those that still have no place are
    left and reported. `check` finds them as `Issue::TimesAtHashedKeys`. It only runs when asked for.
  - `ResealOlderFormats` is new: it seals again, in the current format, what v0.7.1 and older wrote with
    AES-256-GCM and the streams of v0.6.3 and older. Until now they only got the current protection when
    something happened to write them again. It includes the writes that the spool of the backend you pass set
    aside, which `check` reports by the path of their file.
    The writes still queued there in an older format, which would bring it back to the bucket, are reported by the
    path of their spool file, by `check` and in `ApplyReport::unmigrated`: deliver them with
    `SpooledBackend::recover_pending` and run it again. So is a spool file that can't be read.
    One that can't be looked into, because the application has it open or it changed less than a minute ago, is
    `Issue::UnseenSpoolFiles` in `check` and is in `ApplyReport::unmigrated` too, so `is_clean` and `is_complete`
    are `false`. `s3db-inspect compat` prints both, and never delivers what is queued. If the application lets go of
    one while `check` or that step runs, the bucket is gone over once more, so that what it delivered is found too.
  - What `apply` fails to write is in its report and isn't queued in the spool: running it again does it. In the
    shell it would stay in a file of the user who ran it, which the application may not be able to read.
  - `HashIndexes` is a choice, not an upgrade (every release stored indexes the same way): it runs
    `copy_to_hashed` on the indexes given in `ApplyOptions::hashed_indexes`, and never deletes the old entries.
  - `compat::config::upgrade_tree` and `upgrade_section` rename the configuration keys that changed, on the parsed
    tree of any format.
  - Collections under `.conf/` are checked and upgraded too, their tombstones included. Only the prefixes where the
    crate keeps its own records (`.conf/backups/`, `.conf/txn/` and the others in the README) are left out: a
    collection there can't be told from them.
  - `Issue::MixedEntryFields` warns about a `migrate_entries` of v0.6.3 or older that died within its first 200
    entries. It left no record, and running it again transforms twice what it had rewritten. `check` compares the
    fields of the first entries of the collections those releases had migrated before, and of the ones in
    `CheckOptions::collections` (`compat check --collections`). One that had rewritten every entry, or that kept the
    names of the fields, can't be found. If the entries are meant to differ, `migrate::baseline` settles it.
  - `s3db-inspect compat check`, `compat apply` and `compat config` do the same from a shell. `--collection`
    describes a collection with another suffix or with hash buckets, `--index` the indexes of `hash-indexes`, each with a value it has now (`known=` or `known-hex=`), and
    `--algorithm` and `--max-object-bytes` set what `apply` seals with and how large an object it reseals.
    `--spool <dir>` names the directory of the application's spool, which isn't looked at without it.
    A comma that is part of the name of a collection is written `\,`. An
    argument they don't take is an error. `.conf/index-hash.json` is only created once nothing blocks
    `hash-indexes`, and what is missing is said as the flag that gives it.
- `s3db-crypto`: `Cipher::sealed_format` names the format a sealed object is in from its first bytes, without a
  key, with `SealedFormat`, `SealedWith` and `SealedLayout`.
- Before the first write of this release to a bucket, stop every process of an older one, sweeps included. A
  `gc::sweep` of v0.7.x takes the time this release gives an archived version that had none for 1970 and prunes
  the version at once, and one of v0.7.1 ignores what migrations and `reencrypt` record about their rewrites,
  so it can record a pending delete as done. None of them finds the tombstones of this release. Don't resume with v0.7.1 a migration this release began: it writes
  the cursor back without its new fields.
- `key_rotation::reencrypt` leaves an entry that an expiry sweep claimed and didn't finish deleting, with the
  new `SkipReason::ExpiryClaimed`. Sealed again, the entry looked like a new one with no deadline and never
  expired. The next `ttl::expire_due` finishes it.
- `key_rotation::reencrypt` no longer waits for the copy of a pending delete that a backup holds under
  `.conf/backups/`. In a local bucket written by v0.6.3 or older, whose etags repeat, that copy kept it from
  ever completing.
- The records under `.conf/wal/` can't be removed with `delete_prefix`, as the notes of the `wal` module said:
  it refuses every prefix under `.conf/`. `compat::apply` with `Step::RemoveWalRecords` removes them.

### Encryption

- `s3db-inspect` opens buckets with key rotation: `S3DB_PASSPHRASE` is that of
  the active key, and `S3DB_RETIRED_PASSPHRASES` holds those of the retired ones
  as JSON (`{"<key id>": "<passphrase>"}`). It opens one written with encryption
  disabled if `--unencrypted` goes before the command, and refuses that flag in a
  bucket with a `.conf/encryption.json`. `compat apply` also refuses it if it
  finds an encrypted object.
- `s3db-inspect rebind` writes an object back with the algorithm it was sealed
  with. It always used XChaCha20-Poly1305, also in a bucket that uses AES-256-GCM.
- `get_or_create_cipher*` and `get_or_create_keyring*`: of several instances
  starting at once on a new bucket, one could fail with "refusing to initialize
  bucket encryption" because another had just set the bucket up. It now opens the
  bucket with the config the other one stored.

## v0.7.1 - 2026-12-24

### Upgrading and compatibility

- No existing API is removed or changed and no stored format changes.
- Some writes that used to be accepted are now errors (an oversized or too deeply
  nested value, a `run_update` the store can't hold), and so is a retried write
  that can't be confirmed, which used to be `Cas::Conflict`: see Transactions,
  Collections and maintenance, and Resilience and caching.

### Security

- Key derivation wipes Argon2id's 64 MiB of working memory before freeing it.
  The key could be computed from what was left there.

### New APIs

- `SecondaryIndex::reindex`, `MultiIndex::reindex`, `ShardedIndex::reindex`, and
  `reindex_<field>` generated by `#[derive(Entity)]`, make an index again from
  the entries of a collection, with `ReindexReport` and `ReindexConflict`.

### Backups

- A restored bucket has no indexes: lookups by an indexed value find nothing, and
  a unique value can be claimed by somebody else. It always was so and is now
  documented, with a way to make them again from the restored entries:
  `SecondaryIndex::reindex`, `MultiIndex::reindex`, `ShardedIndex::reindex`, and
  `reindex_<field>` generated by `#[derive(Entity)]`. Run them before letting
  writers in. They only add; a unique value the index gives to something else is
  left alone and listed in the `ReindexReport`.
- With a cache in front of the bucket, `backup_collection` no longer copies what
  another process has replaced, or misses what it has created, and
  `restore_collection` no longer resumes from an outdated cursor, which wrote a
  page of entries again over newer ones before failing.
- With a cache in front of the source, `backup_blobs` no longer copies a blob
  another process has replaced, misses one it has created, or fails on parts
  already swept.
- With a cache in front of the backup, `restore_collection` and `restore_blobs`
  no longer read objects of a backup since removed with `delete_backup`, under an
  id that was then used again.

### Resilience and caching

- `RetryBackend`: a write that had to be retried, and whose outcome can't be read
  back, is now an error. It was reported as `Cas::Conflict`, so when it had landed
  `Collection::update` applied the change a second time.
- With a cache in front of the bucket, `ReadSnapshot::get` no longer shows a
  value replaced before the snapshot was opened, or one written or created after
  it, because of what this process had cached. It now reads each version's time
  from the bucket every time.
- With a cache in front of the bucket, these no longer act on what another
  process has replaced since:
  - `Blob::sweep_orphan_parts` and `sweep_all_orphan_parts` could delete the
    parts of a blob in use.
  - `gc::sweep` could prune the archived version a tombstone needs for
    `Collection::restore`, or one younger than `history_max_age`.
  - `backup_collection` and `backup_blobs` could write over a finished backup
    under the same id before refusing it.
  - `migrate_entries` could pass over an entry, which then kept the old shape.
  - `Collection::restore` could bring back an older value than the last one
    deleted, or refuse to.
  - `Blob::delete` could report as deleted a blob that stayed in place,
    `retry_pending_purge` a delete still pending, and `Blob::put` left behind
    the parts of the blob it replaced.
- `Collection::delete`, `delete_without_archive` and `retry_pending_purge` no
  longer trust a cached absence: an entry another process had just created was
  reported as deleted and left in place.
- `Collection::put_versioned` archives the value it replaces even if another
  process wrote it after this one cached the entry. The write went through
  and that value was lost.
- With `CacheConfig::max_bytes` set, reading an object larger than it no longer
  empties the cache: that object is left uncached and the others stay.

### Transactions

- `txn::run`, `run_with_publisher` and `run_update` refuse a value over
  `MAX_OBJECT_BYTES` or one that nests 256 arrays or maps or more on every
  backend. `local` buckets on redb stored them, and the nested ones could not be
  read again. An oversized one already stored can still be read, but not written
  again at that size.
- `s3`/`r2`: a `txn::run` with a key over 1024 bytes fails, as before, but no
  longer leaves a record that `txn::recover_stale` can't roll back and that made
  every call return an error. Records already left like that go too.
- `s3`/`r2`: `run_update` still refuses a key over 746 bytes, whose lock doesn't
  fit in S3's 1024, but no longer leaves the locks of the other keys and a record
  that `recover_stale_updates` can't resolve. Those already left are released.
- `s3`/`r2`: a `run_update` that creates a key S3 can't list (one with a control
  character, U+FFFE or U+FFFF) writes nothing. It used to commit, write some of
  the other keys and return an error, with its locks and record left for good.
  `recover_stale_updates` now finishes those already left: it writes the other
  keys, and drops the value of the impossible one with a warning in the log.
- `files` engine: a transaction with a key it never accepts (`../x`, `x.s3dbrev`,
  `a//b`) can always be recovered. A `txn::run` with `../x`, or a committed
  `run_update` with any of them, made every `txn::recover_stale` or
  `recover_stale_updates` return an error. Those already left are resolved: the
  other keys of the `run_update` are written, and the impossible one is dropped
  with a warning in the log.
- `files` engine: a `run_update` that creates a key the engine reserves
  (`x.s3dbrev`) or takes for another (`a//b`) writes nothing and returns an error.
  It used to commit, write some of the other keys and only then fail.
- `files` engine: `recover_stale_updates`, finishing a committed `run_update` that
  created `a//b`, no longer overwrites `a/b` when that key exists. Its value was
  lost: what replaced it couldn't be decrypted under that name.
- `files` engine: a transaction with a key whose files the file system can't name
  still fails, but no longer leaves a record that makes every sweep return an
  error; those already left are resolved. With names of 255 bytes at most, that is
  a key over 180 bytes in `run_update` (its lock holds it in base64), and one with
  a segment over 246 bytes, or a NUL, in either. These errors are no longer retried.
- `files` engine: a `run_update` that creates both `a` and `a/b`, which can't be a
  file and a directory at once, writes nothing and returns an error. It used to
  commit, write `a` and only then fail, with its locks and record left behind and
  every `recover_stale_updates` returning an error. One that clashes with a key
  already stored fails as before, but no longer leaves its locks for the sweep.
- `files` engine: a `txn::run` creating `a/b` where `a` is stored, or `a` where
  `a/b` is, still fails, but can be rolled back: every `txn::recover_stale`
  returned an error. Those already left are rolled back too. Reading such a key
  now says that it doesn't exist, as on the other engines, instead of failing.
- `recover_stale_updates`: a key of a committed `run_update` that can't be written
  yet (on the `files` engine, `a/b` while `a` is stored) no longer holds up the
  others. The keys after it stayed unwritten and all of them locked, and every
  sweep put back the old value of those before it over any newer `put`. Now the
  others are written and unlocked; that one stays locked, with its value kept,
  and is tried again by each sweep, which still returns an error until it lands.

### Collections and maintenance

- `atomic::put_with_index` refuses a row or a pointer over `MAX_OBJECT_BYTES`
  (256 KiB), as every other write of an entry does. One already stored can still
  be read, but not written again at that size.
- `Collection::restore` refuses an archived entry that nests 256 arrays or maps
  or more, instead of bringing back one that no read accepts. Flatten it first
  with `migrate::migrate_history`, which reads up to 1024 levels. Neither that
  check nor finishing an interrupted `run_update` over such a value can overflow
  the stack any more.
- An overwrite or a delete interrupted while it archives a value whose etag
  already names an older one (as `local` buckets from 0.6.3 have) no longer
  leaves the newer value with the older one's creation time. `ReadSnapshot`
  could then show it at a time before it existed.

### LSM tables

- `Table::get_typed`, `scan_typed` and `scan_typed_where` return an error for a
  row that hasn't been flushed yet and doesn't match the table's schema, as they
  already did for a flushed one. A log written without the schema, or by v0.6.3
  or older, can hold such a row; it used to be returned with values of another
  type. The error names its key, and deleting that key clears it.

### Encryption

- `key_rotation::reencrypt`: a delete that isn't confirmed while it runs is
  still finished by the next `gc::sweep`. If the entry had just been rewritten,
  the sweep recorded the delete as done and the entry stayed.

### Tools

- `s3db-inspect --local <dir>` also opens a directory of the `redb` engine. It
  took every directory for a `files` one and failed, asking for a setting that
  only `--config` has.

### Documentation

- Documented on `Collection::list_names_page`: pages come in the order of the
  keys, not of the names as it said. `a-b` comes before `a`, and a collection
  with a hash prefix has no order to speak of. `list_names` does sort by name.
- Documented on `SecondaryLsmIndex`: integers go in as `ordinal::encode_u64` or
  `encode_i64`. The big-endian bytes it recommended nearly always contain a
  `0x00`, which the index refuses.
- Documented on `ReadSnapshot`: it only sees the past of entries replaced with
  `put_versioned` or removed with `delete`. After a `put`, an `update` or a
  transaction it returns the newer value.
- Documented on `atomic::put_with_index`: an update that changes the indexed
  value leaves the old value's pointer in place, to be released afterwards.
- Documented on `Cas::Conflict`: if a write landed, its reply was lost and another
  writer replaced it before the retry, it is still reported as a conflict, so
  `Collection::update` can apply a change twice. Store an operation id with the
  value where that matters.

## v0.7.0 - 2026-12-23

### Upgrading and compatibility

- Don't run v0.6.3 and this code against the same bucket at once, a shard
  rebalance included.
- Encryption config: `.conf/encryption.json` of a bucket created by this
  version, or migrated by `migrate_unwrapped_meta`, has two new fields,
  `format` and `bucket_id`. v0.6.3 refuses to open such a bucket, reporting a
  wrong passphrase, and never rewrites the file. Configs v0.6.3 wrote open as
  before and keep their format through passphrase changes and key rotations, so
  v0.6.3 can still open them.
- LSM tables: upgrade readers before writers. New SSTables carry a marked
  bloom filter that v0.6.3 refuses, so rolling back after a flush or a
  compaction leaves tables it can't read. Old SSTables stay readable; their
  filter is ignored until a compaction rewrites them.
- Streams: upgrade readers before writers. `Cipher::seal_stream` writes a new
  format that v0.6.3 and older refuse to open ("unknown cipher algorithm"),
  never returning wrong data. Existing streams stay readable, but without the
  new protection until they are sealed again.
- LSM manifests and logs now record which flush they follow. v0.6.3 reads the
  manifests but refuses a log this version wrote to: before rolling back, flush
  and close every table, then move its log away.
- Migrations: `migrate_entries` and `migrate_history` refuse an unfinished
  migration started by v0.6.3 or older while it still has entries left, since
  some may be rewritten already. Finish migrations before upgrading. One that
  died within its first 200 entries left no record and can't be detected.
- The migration record (`<prefix>/.schema.json`) has new fields
  (`history_applied`, `history_in_progress`, `in_progress.pending`).
- A `Backend` implemented outside this crate needs `delete_cas` for
  `Collection::delete`, `Blob::delete`, `ShardedIndex::complete_rebalance`,
  `expire_due`, `clear_expiry`, transaction rollback and `restore_collection` over
  an entry deleted since the backup or one with a deadline to clear. Releasing a `WriterLease` or a
  `run_update` lock works without it.
- Transactions left unfinished by v0.6.3 or older: `txn::recover_stale` removes
  their record and never deletes their keys, so a batch may stay half applied
  and need cleaning up by hand. It logs a warning for each; the full keys are
  only logged at debug level (target `s3db::detail`). To know them beforehand,
  read the records under `.conf/txn/` before the first `recover_stale`.
- Creation times (`<prefix>/.created/<name>.json`) have a new optional field,
  `last_created_at_ms`, and those of archived versions
  (`<prefix>/.history/<name>/<etag>.meta.json`) have `created_at_ms`. v0.6.3 reads
  both records and ignores the fields; records without them are read as before.
- `run_update` records can carry a new `packed` field, for values JSON can't
  hold. v0.6.3 reads such a record but ignores the field: if its
  `recover_stale_updates` finishes the transaction, it writes the JSON form, the
  same damaged value it always wrote for those types. `txn::run` records don't
  carry it, though v0.6.3 leaves in place such a value of a batch it rolls back,
  and its sweep fails if the value holds raw bytes. Old records are read as
  before.
- The mark an expiry sweep leaves while it deletes an entry
  (`<prefix>/.expiry-at/<name>.json`) has a new `claim` field. v0.6.3 reads it
  and ignores the field; marks it left are still finished, on whatever entry the
  name holds.
- A `ShardedIndex` rebalance marks the entries it is moving (first byte `0xc1`).
  v0.6.3 can't read a marked entry and reports it as invalid. The mark goes when
  the move is over, except on a few: those of a run that died, or of a claim
  made while its entry was being moved. Unmarked entries are read as before.
- `CacheBacking::Disk`/`Redb` now work in a private subdirectory of `dir`. The
  files older versions wrote as `dir/<key>` are not removed: delete them by
  hand once.
- `local` engines: a written key gets a clock-based (microseconds) etag, still
  a `u64` that v0.6.3 reads.
- Backups of a collection whose prefix contains `/` are stored under a new
  layout. Older backups can still be restored; v0.6.3 doesn't find the new
  ones.
- v0.6.3 restores a new backup without its archived versions, creation times and
  expiry deadlines, and can't go on with a restore that this version left
  unfinished among them. This version finishes one that v0.6.3 started, going
  through the entries again if the backup has times.

### Breaking changes

- `Collection::delete` returns an error when the delete isn't confirmed,
  instead of `Ok`. The tombstone stays `Pending` and is settled as before; the
  entry may or may not still be there. Index, sharded index and `Blob` removals
  do the same.
- `ExpiryReport` has a new field, `unarchivable`. A soft expiry of an entry that
  can't be decrypted used to fail every sweep, which also kept
  `MaintenanceScanner` from reaching GC and the collections after it, and left
  `set_expiry` and `clear_expiry` refusing the entry. It is now counted there and
  logged, and keeps its deadline.
- `migrate::baseline` refuses while a migration is unfinished, instead of
  discarding its cursor. `migrate::abandon_migration` gives one up.
- An entry, index value or transaction record that nests 256 arrays or maps or
  more is refused, on writing and on reading, instead of risking a stack overflow
  that aborts the process. One already stored has to be flattened with
  `migrate::migrate_entries`, which still reads up to 1023 levels. LSM rows keep
  their own limit.
- REST (`rest` feature): such an entry is answered with an error, and a map key
  that is itself an array or map is shown as a numbered placeholder instead of
  its JSON, which doubled the answer at every level.
- Each `local` engine refuses a directory holding the other's data: `redb` one
  with `files` objects and nothing of its own, `files` one with a used
  `s3db.redb`. After `s3db-local-migrate`, set `engine = "redb"`; to roll back,
  move `s3db.redb` out of the directory first. The `files` engine no longer
  lists `s3db.redb` as an object, nor creates a key by that name.
- `TxnOp` and `UpdateOp` have a private field: build them with
  `TxnOp::create`, `UpdateOp::create` or `UpdateOp::update`, which also take a
  `serde_json::Value`.
- `s3`/`r2`: `Backend::delete_cas` is a permanent error on an endpoint that
  ignores `If-Match` on `DELETE`, where it used to delete whatever was there,
  a newer version included. Cloudflare doesn't list that condition as supported
  on R2. `Collection::delete`, `Blob::delete`,
  `ShardedIndex::complete_rebalance`, `expire_due` and transaction rollback
  fail there too; releasing a `WriterLease` or a `run_update` lock still works.
  To find out, the first `delete_cas` of each backend writes and removes an
  object under `.conf/s3-delete-probe/`, which the credentials must allow.
- `InProgress` and `SchemaState` have new public fields, so code that builds
  them field by field no longer compiles.
- `EncryptionConfig` has two new public fields, `format` and `bucket_id`, so code
  that builds one field by field no longer compiles.
- Empty index values are refused: claiming, resolving or releasing `""` fails,
  including the generated `claim_x`/`release_x`. The typed API refuses to
  claim an empty key; an existing one can still be resolved and released.
  Generated `find_by_x` returns `None` if the entity no longer holds the value.
- `gc::sweep` history pruning now covers deleted entries (keeping the version
  a tombstone would restore). `gc::sweep` also deletes expired snapshot leases.
- LSM compaction deletes SSTables over an hour old under `{root}/sst/` that no
  manifest lists.
- LSM tables refuse a second open handle on the same WAL (a `<wal>.lock` file
  is created beside it), damage in the middle of a WAL, `rows_per_block = 0`,
  and a `put` on a typed table whose bytes aren't a valid row.
- `backup_collection` includes archived versions and fails if one can't be opened
  (`Collection::forget_history_version` removes it). `BackupManifest` and
  `RestoreProgress` have new public fields, and `RestorePhase` two new variants,
  `History` and `Times`.
- `backup_collection` includes creation times and expiry deadlines and fails if one
  can't be opened; delete the object the error names. `restore_collection` gives
  each restored entry the deadline it had in the backup, or none if it had none,
  instead of leaving the one there. An entry whose deadline has passed since is
  deleted by the next sweep.
- `backup_collection` refuses a `backup_id` that already names a finished
  backup of that collection, and an interrupted one holding entries that have
  since been deleted.
- `Collection::list_names_page` with `limit = 0` is an error.
- The `local` files engine refuses to create keys that collide with its own
  files (`*.s3dbrev`, `*.s3dblock`, its temporary files) or that are another
  spelling of a path (`a//b`). Existing ones stay readable.
- Empty passphrases are refused when creating, changing or rotating a key.
  Opening a bucket that already has one still works.
- `get_json` and the config readers report an existing, empty object as an
  error instead of returning the default value.
- The REST server answers `403` unless the request's host is `localhost` or a
  loopback address (or the bound address; any IP address for a wildcard bind).
- `MultiIndex::contains`, `members` and `count` take the cipher and open every
  entry they count, one request each: anyone who could write to the bucket
  could add a member (to a group of administrators, say) by creating an object
  with the right name. An entry that doesn't open is an error.
  `members_unverified` and `count_unverified` still answer from the listing.
- `Collection::list_all`, `find_all` and `MultiIndex::members_with` return an
  error when an entry can't be read, opened or parsed. They used to leave it
  out, so a wrong key looked like an empty collection. An entry deleted while
  listing is still left out.
- Creating an entry or a blob whose name is longer than 512 bytes is an error
  (`Collection::put`, `put_versioned` and `update`, `Blob::put`,
  `atomic::put_with_index`). One already stored can still be read, overwritten,
  deleted, restored and backed up.
- `Table::open` refuses a log holding rows from before a flush that isn't its
  own: another writer has published since, or the log is an old copy. They used
  to replace the newer rows. Move the log away to open the table without them.
  Opening for writing now reads the manifest, so it needs the bucket.
- With a `WriterLease`, `Table::open` also refuses rows logged under an earlier
  lease once another holder has opened the table, even if that one never
  flushed: flush before `release_lease`. Opening takes two more requests, and a
  clone of the lease kept outside the table can no longer renew it. A writer
  whose lease was taken over can't publish over a flush of the new holder.
- Releasing a lease leaves `{root}/WRITER-LEASE.json` in place, held by nobody.
- `lsm::LeaseRecord` has two new public fields, `generation` and `last_opened`.
- A writer refuses a manifest older than the one it last wrote or its log
  follows, so an old copy put back in the bucket (or the manifest deleted) no
  longer drops what was flushed since. After restoring or deleting a table on
  purpose, move its log away too, even an empty one. Read-only tables and
  `lsm::compact` can't tell.
- `lsm::Manifest` has a new public field, `generation`, of the new type
  `lsm::Generation`: the flush count, a random id per flush and the lease
  generation of the writer.
- LSM tables refuse a `put` or `put_typed` whose key is longer than 4 KiB
  (`SecondaryLsmIndex::put`: both keys together). Longer keys already stored can
  still be read, scanned and deleted, but not overwritten.
- `Table::open` refuses a `TableConfig::root` that is empty or has an empty, `.`
  or `..` component (`t/`, `a//b`, `../t`), and a `WriterLease` acquired for
  another root. On some backends such a table took rows and could never flush
  them. `Table::open_read_only` still reads one already stored. Before upgrading,
  flush such a table: rows left in its log can't be recovered by opening it.
- `Blob::delete` takes the cipher: `delete(backend, cipher, name)`. It deletes only
  the parts the manifest names. Those of an interrupted write under that name,
  or left by a delete that was itself interrupted, now wait for
  `Blob::sweep_orphan_parts`; calling `delete` again doesn't remove them.
- `delete_prefix` refuses a prefix that covers or lies inside `.conf/`: `"."` or
  `".conf"` deleted `.conf/encryption.json`, and with it access to all data.
  An old backup goes with `backup::delete_backup`, anything else key by key.
- `Collection::delete`, and a soft expiry, return an error and delete nothing when
  the copy `restore` needs can't be stored, or when the entry can't be decrypted
  (it may be sealed under another key). They used to delete it for good.
  `Collection::delete_without_archive` removes such an entry on purpose.
- `Collection::restore` refuses when the name holds a different value, written
  after the delete, instead of replacing it. It also brings back fields the type
  doesn't have.
- `KeyRing::active` is gone. Pass `KeyRing::cipher` to collections, blobs, LSM
  tables and everything else, and take a new one after `rotate`: it seals with the
  active key and opens with the retired ones. The active key alone, which made
  older data unreadable after a rotation, is now `KeyRing::active_only`.
- `forget_key` checks every object in the bucket first and refuses while one
  needs the key or can't be opened with any other. `forget_key_unchecked` doesn't
  look.
- `KeyUsageReport` has a new field, `unreadable`, and is no longer `Copy`.
  `scan_key_usage` now counts LSM SSTables and objects over the decompression
  limit, which it used to take for not needing the key.
- A stored value with bytes left over after it is an error wherever this crate
  decodes one: entries, indexes, LSM manifests and blocks, spools, migrations,
  REST. They used to be ignored, so with encryption disabled one flipped bit
  could make an LSM manifest read as an empty table, and the next flush dropped
  its SSTables for good. `Table::put` on a table with a schema refuses such a
  row too.
- Reading an LSM table with a schema is an error where a stored column is of
  another kind than declared, as when the table is opened with a different
  schema. It returned values of the stored kind, and compaction always failed.

### Security

- The encryption config of a new bucket carries a random bucket id under its
  authentication tag. It also carries a format number, so that a config from a
  later version is refused by name instead of as a wrong passphrase.
- A bucket can be pinned, so that another one under the same passphrase served
  whole in its place is refused (see New APIs). Without a pin such a swap still
  can't be detected: pin every bucket and give each its own passphrase.
- REST server: closes DNS rebinding, over HTTP/1 and HTTP/2.
- Object keys and entry names are kept out of log messages above `debug`
  level (the `s3db::detail` target carries the full errors).
- `s3db-inspect` and `s3db-local-migrate` escape control and text-direction
  characters in what they print from the bucket.
- Key rotation and passphrase changes verify the stored encryption config
  before signing it again, and a stale `KeyRing` can't rotate or forget keys.
- The data key unwrapped at bootstrap is wiped from memory.
- R2 `account_id` is validated, so it can't redirect signed requests to
  another host.
- With encryption disabled, a forged blob manifest can no longer make
  `Blob::get` allocate or panic on its declared sizes.
- A failed or cancelled `Cipher::open_stream` deletes its partial plaintext.
- `Cipher::seal_stream` binds every chunk to its stream with a random id, so
  chunks from two versions of the same object can no longer be combined into
  one that opens. With encryption disabled this only catches accidental mixes.
- LSM compaction refuses an SSTable with blocks cut out, which takes no key to
  do. It used to drop their rows, bring deleted ones back and delete the
  original.
- A hostile or damaged object nesting hundreds of levels can no longer overflow
  the stack and abort the process, or make the REST server's answer grow
  exponentially (see Breaking changes).
- Creating an object with the right name no longer makes it a `MultiIndex`
  member (see Breaking changes).
- `delete_prefix` can no longer delete the encryption config (see Breaking
  changes).

### New APIs

- `BucketFingerprint` identifies a bucket and its data key; it isn't secret and
  is stored as text. Get it from `bootstrap::bucket_fingerprint` or
  `KeyRing::fingerprint`, keep it outside the bucket, and open with
  `bootstrap::open_pinned_cipher` or `key_rotation::open_pinned_keyring`, which
  refuse any other bucket and never create one. It survives `change_passphrase`
  and changes with `rotate`. Works for existing buckets too.
- `migrate::migrate_history`: opt-in rewrite of archived versions, replacing
  the originals. `PendingRewrite` is exported.
- `backup::backup_blobs` / `restore_blobs`.
- `backup::abandon_restore`: gives up an unfinished `restore_collection` whose
  backup is damaged or gone, so that another backup can be restored there. What it
  had restored stays. Needs `Backend::delete_cas`.
- `backup::delete_backup`: deletes everything under one backup id. Cut off halfway,
  it never leaves a backup that restores as if it were complete; run it again.
- `Cipher::open_stream_to`, `open_stream_verified`, `opens_stream_start` and
  `STREAM_START_LEN`.
- `key_rotation::reencrypt`: moves everything in the bucket to the active key
  after a rotation, next to live traffic. Run it again if it was interrupted or
  its report isn't complete.
- `Cipher::with_retired_keys`, `Cipher::reseal`, `Cipher::reseal_stream` and
  `Cipher::authenticates`.
- `Cipher::open_oversized`: recovers objects that v0.6.3 and older compressed
  beyond what `open` agrees to decompress, up to a size you give. `open` keeps
  its limit.
- `Table::recover_oversized`: the same for an LSM table. Merges its SSTables into
  one that every read accepts, if any holds blocks v0.6.3 compressed beyond that
  limit.
- `Backend::get_stream_to` (`streaming` feature) and `Backend::evict`, both
  with default bodies. Custom decorators should forward them
  (`ThrottledBackend` may still copy a download through a temporary file).
- `Backend::get_uncached`: a read answered by the store, not by a cache. The
  default body evicts the key and reads it; custom decorators should forward it.
- `TypedCache::begin_read` / `TypedRead`: fill a miss through it so a value
  replaced during the read isn't cached.
- `SecondaryIndex::try_release_typed`, `MultiIndex::try_remove`.
- `SecondaryLsmIndex::open_read_only` and `table`.
- `FilesBackend::etag_floor`, `RedbBackend::bulk_load_with_etags`.

### Backend drivers

- `s3`/`r2`: under `RetryBackend` a delete, `get`, `get_range` or listing is no
  longer retried by the SDK as well (up to 20 attempts before), and a retried
  `delete_many` sends only the keys that failed. Between attempts there is only
  `base_backoff`, shorter than the SDK's: raise it or `max_retries` to ride out
  longer outages. The later pages of a listing keep the SDK's retries.
- `s3`/`r2`: listings ask for URL-encoded keys, so a key already stored with a
  character XML can't carry (`U+FFFF`, `U+FFFE`) no longer breaks the listing
  of its prefix.
- `s3`/`r2`: conditional writes and deletes are no longer retried by the SDK,
  so a lost reply is an error rather than a conflict with your own write. Use
  `RetryBackend`, or treat the error as "may have been applied".
- `s3`/`r2`: requests now time out; an object with no `ETag` is an error
  instead of "not found".
- `s3`/`r2`: a bucket that doesn't exist is an error. It used to read as an
  empty one: every key absent and every `delete` confirmed.
- `s3`/`r2`: `put_cas` over a key deleted since it was read is a
  `Cas::Conflict`, as in the `local` engines, not a permanent error.
- `s3`/`r2`: a listing the endpoint cuts short without saying how to continue
  is an error. `list_prefix` returned the part it had as if it were everything,
  and `list_page` ended at an empty page that had more after it.
- `s3`/`r2`: a `RequestTimeout` is retried, other 4xx no longer are (408, 409
  and 429 apart), and a 409 that is not about the condition is an error instead
  of a `Cas::Conflict`.
- `s3`/`r2`: a new key XML 1.0 can't carry (`U+FFFE`, `U+FFFF`, control
  characters) is refused, and `put_stream` refuses a file over 5 GiB before
  sending it.
- `s3`/`r2`: a write to a key over 1024 bytes, which S3 never takes, is refused
  before sending it. Such a write used to stay in the spool for good, retried
  by every `SpooledBackend::recover_pending`; one already there is now dropped
  with a warning, and is in neither count of the `RecoveryReport`.
- `SpooledBackend::recover_pending` logs a warning for a queued write the store
  rejects in a way retrying won't fix, such as a `403`. It stays queued, for
  when the credentials or the clock are put right.
- `r2`: the SDK's CRC32 checksums are only sent where an operation requires
  them, instead of on every upload.
- `s3`/`r2`: a failed delete, reported as unconfirmed, is no longer a
  success to the resilience stack: it counts in `..._errors_total` and, unless
  the request was at fault, is retried and counts against the circuit breaker.
- `s3`/`r2`: backends that share a spool directory, as two do with the default
  `local_dir`, no longer replay each other's pending writes.
- `local` `redb` engine: several processes, and several backends in one process,
  can have the same directory open and write to it; a second one used to get an
  error. v0.6.3 and older still need it to themselves: whichever comes second,
  an old process or a new one, is refused. Where the filesystem has no byte-range
  locks, or the directory isn't writable, it is still one process at a time.
- `local`: etags are never reissued after a delete.
- `local` files engine: invalid keys are permanent errors, and listing a page
  stops at its end.
- `s3db-local-migrate` keeps etags and skips temporary and database files.

### Resilience and caching

- Caches no longer keep a value read before a concurrent write, delete or
  `put_stream`, and on-disk caches sharing a `dir` no longer interfere.
- A write that fails or is cancelled may still land: `CachedBackend` leaves its
  keys uncached for one `ttl`, `RequestCache` for the rest of its life.
- `WriteCoalescer` keeps a write pending, and retries, until it is stored.
- Circuit breaker: a cancelled trial call reopens it, permanent errors don't
  open it, and a zero limit is treated as one.
- A damaged spool file no longer blocks recovery of the others.
- `SpooledBackend::recover_pending` counts a spool file that `redb` panics on
  while closing it as still pending, instead of panicking itself.
- A write the driver refuses without sending it, such as a key S3 can't list, is
  not left in the spool to be retried for ever. Other failed writes stay queued,
  those rejected for a reason that can be fixed (credentials, clock) included.
- `BatchLoader` bounds the tasks it spawns, not only the fetches.

### Transactions, collections and maintenance

- Transactions, `set_expiry`, `clear_expiry` and `expire_due` no longer decide
  on cached reads. `run_update` could overwrite another process's write made
  after the caller's read, and a sweep could drop a deadline another process had
  just set. They make more requests when a cache is in the stack.
- Transactions store values exactly as `Collection::put` does. `IpAddr`,
  `Uuid`, raw bytes, maps with number keys and NaN were written in their JSON
  form, which the typed read of the key then refused.
- A transaction that failed and was rolled back no longer comes back through
  the spool: `SpooledBackend::recover_pending` doesn't replay transaction
  records, locks or the keys a `txn::run` batch creates. Other writes,
  including those of an already committed `run_update`, are still replayed.
- Recovery no longer reverts writes newer than a `run_update`, rolls back only
  what the transaction itself wrote, stops a swept transaction from
  committing, and frees leftover records and locks.
- Recovery of a `txn::run` left unfinished by v0.6.3 or older no longer deletes
  any key. It took every key holding the value of the batch for its own, and
  could delete somebody else's. The leftovers of such a batch have to be
  cleaned up by hand, see Upgrading and compatibility.
- `txn::recover_stale` removes a record that a v0.6.3 sweep claimed and left
  behind. It used to stay for good, and `reencrypt` skipped its keys.
- `txn::recover_stale` and `recover_stale_updates` go on after a record they
  can't read or finish, and return the first error at the end. One damaged
  record kept every later transaction unfinished and its keys locked.
  `txn::run` no longer turns a conflict into an error because of such a record.
- `run_update` and `txn::run` refuse an empty key. `run_update` used to panic
  after storing its record, and every later `recover_stale_updates` panicked on
  it, leaving the ones after it unfinished; `txn::run` left a record that
  `recover_stale` could never roll back. Such records are now cleaned up.
- A `txn::run` stalled for longer than `max_age` could create one more key after
  `txn::recover_stale` had rolled it back, and die, leaving half a batch for
  good. The record of what a call rolled back now stays until one at least
  `max_age` later, and if the `run` never returned, a small object with its keys
  then stays under `.conf/txn-aborted/`. Every call checks those keys and
  deletes what such a `run` created. Update every process that calls
  `recover_stale`: an older one forgets the transactions it rolls back.
- `Collection::delete` and purge retries delete only the version they
  archived; history listings leave out nested names.
- `Collection::restore` and `gc::sweep` no longer remove the tombstone of a delete
  made while they run, which left that delete impossible to undo. A slow
  `delete` no longer makes `restore` bring back a value older than the last one
  deleted.
- An entry that v0.6.3 or older deleted and created again on a `local` engine can
  have the etag its earlier value is archived under. Deleting or overwriting it no
  longer leaves the current value out of the history, where `restore` brought back
  the earlier one. Both are kept: the earlier one becomes version `<etag>.2`.
- `ReadSnapshot::get` no longer returns a value written while it was reading, nor
  the one written after it when an earlier attempt to replace or delete the entry
  had failed. `put_versioned` and `delete` change nothing and return an error when
  the time the old version was archived can't be recorded.
- `ReadSnapshot::get` returns `None` for an entry that was deleted at that moment
  and created again, or restored, afterwards; it used to return the new value.
  `Collection::created_at` is still the first creation. Entries created again by
  v0.6.3, or with plain `put`, can't be told apart. Archiving a version takes one
  more read.
- `gc::sweep` goes on past a tombstone it can't read, keeping that entry's
  history, and returns the first such error at the end. One damaged record kept
  every other delete from being retried.
- `Blob::delete` keeps nested blobs, and the parts of a blob being created under
  the same name at the same time.
- `Blob::put` no longer deletes the parts of the blob it has just stored when a
  retried write conflicts with itself: that is now `Cas::Ok`.
- TTL: a later sweep finishes an expiry that failed halfway, and one failing
  entry no longer stops the sweep.
- TTL: reusing a name whose expiry was left half done no longer deletes the new
  entry, and `set_expiry` works on it at once. An entry rewritten after a sweep
  that died before deleting it is also kept, and needs a new deadline.
- TTL: setting again a deadline that was just being replaced, cancelled or swept
  could lose its marker, and the entry never expired. `set_expiry` now makes up
  to three more requests, and a sweep up to four more per due entry.
- TTL: an entry whose deadline was set to `u64::MAX` ("never") can be given
  another one. `set_expiry` took it for an expiry in progress and refused.
- TTL: `clear_expiry` fails while a sweep is deleting the entry. It used to
  return `Ok`, and the entry was deleted all the same.
- `ShardedIndex` claims stay unique across a rebalance.
- `ShardedIndex` returns an error when a rebalanced index has lost its
  `.shard-epoch.json`, instead of offering its claims again: restore that object
  from a backup. An index that was never rebalanced takes one more listing every
  five seconds of use.
- `ShardedIndex` reports a shard layout record with impossible values as an
  error. Rebalances and `occupancy` could list 2^31 shards because of one.
- `ShardedIndex::release` no longer deletes a claim somebody else made after the
  one it was asked to release was already gone.
- `ShardedIndex::resolve` could report a claimed value as free for up to 5
  seconds after a rebalance began, having looked in the old layout only, and
  `release` could return `Ok` leaving the moved claim in place. Both now read the
  shard layout again before answering: one more request per lookup, hit or miss,
  which a cache in the stack can answer.
- A `ShardedIndex` rebalance that failed or died could bring back a claim
  released meanwhile, for good. What it copies is now provisional until it has
  seen the old key again, and a claim takes the place of a copy left behind.
  Moving an entry takes 8 requests instead of 3.
- `ShardedIndex` claims, releases and rebalances no longer decide on cached
  reads. Behind a `CachedBackend`, a claim could be acknowledged on a layout
  another process had already abandoned, giving one value two owners.
- `resolve_range` compares its bounds with the raw values; inverted bounds
  return nothing.
- `#[derive(Entity)]` works with raw identifier fields (`r#type`).

### Backups

- Restoring a backup brings back when each entry was created and when it expires. A
  restored entry used to lose its deadline and never expire. Backups taken before
  this still restore, without either.
- `restore_collection` reads the whole backup before its first write. A missing or
  damaged object used to leave the collection half restored, and closed to the
  restore of any other backup.
- `restore_collection` no longer adds the backup's tombstone to an entry created
  again since, which left it live and deleted at once.
- `restore_collection` removes the tombstone of an entry deleted after the backup
  when it brings that entry back; it used to stay beside the live entry. The
  deleted value is still among its archived versions.
- `restore_collection` records when it brought a deleted entry back, as
  `Collection::restore` does, so `ReadSnapshot::get` no longer returns it for a
  moment when it was deleted.
- Restoring a backup brings back the archived versions, so an entry deleted before
  the backup can be restored in a bucket that never had it. They are added to the
  history already there: one whose etag names another value becomes version
  `<etag>.2`.

### Migrations

- A resumed migration neither skips nor transforms an entry twice, and starting
  a second runner takes over from the first, which fails. The record now keeps a
  digest of each rewrite before it is made (`PendingRewrite::new_digests`), so a
  resume knows whether it landed; it used to save its place once per 200 entries,
  and transformed again those rewritten after the last save.
- An entry that keeps losing to a conflicting writer now stops the migration,
  which reports it in `conflicted` and isn't recorded as applied: run it again.
  It used to go past the entry and record itself as applied, leaving that entry
  unmigrated.
- `migrate_history` refuses if an earlier migration's history pass was skipped
  and archives from before it remain.
- Writers have to keep the old shape until the migration is recorded as applied:
  a value in the new shape written over the entry an interrupted run stopped at
  is transformed again.

### LSM tables

- Fixes for rows lost or unreadable: failed or in-progress flushes, torn or
  partly written WAL tails, failed WAL writes, WAL directory sync, typed JSON
  nulls, deeply nested rows, and filtered scans returning replaced values.
- A damaged end of the log an interrupted flush left (`<wal>.rotating`) is
  reported as a warning. The rows in it were dropped silently. The damaged file
  is kept as `<wal>.damaged-<n>`, which the warning names, instead of being
  deleted; nothing reads it again, so remove it by hand once examined.
- Keys over 4 KiB from an older version no longer block every flush: the manifest
  records a shorter bound for them, which v0.6.3 reads too.
- A full manifest is detected before uploading, and maintenance compacts and
  flushes again.
- Cached read-only tables keep working after a compaction.
- Writer lease: an interrupted renewal no longer loses it, and a holder can't
  adopt a lease taken over from it.
- `LeaseRecord::acquired_at_ms` keeps the time the lease was acquired; renewals
  used to reset it.
- A table whose renewal finds its lease taken over stops writing at once, not
  when its last renewal expires, and doesn't publish a flush already under way.
  `Table::release_lease` waits for a flush under way.
- Releasing a lease that another process took over under the same holder id no
  longer frees that process's lease.

### Encryption

- Compression never produces an object that `open` would refuse.
- Opening a keyring bucket as a single-key one, or the reverse, says so.
- Rotation and passphrase changes that landed but reported a conflict are
  recognised.
- `scan_key_usage` counts stream-sealed objects.

### Performance

- LSM blocks are also cut at about 1 MiB, whatever `rows_per_block` says.
- The empty-bucket check before initialising encryption lists one page only.

### Tools and metrics

- `s3db-inspect verify` checks SSTables block by block; large stream-sealed
  objects are listed, not checked.
- Prometheus output has one `# TYPE` line per metric and escaped label values.
- A clock set before 1970 no longer panics.

### Packaging

- Each published crate carries the license text and a README, and has keywords,
  categories and the repository URL.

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
