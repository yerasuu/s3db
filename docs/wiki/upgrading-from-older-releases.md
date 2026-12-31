# Upgrading from older releases

[Wiki index](README.md)

For what changed in 0.8.0 and what to do before its first write, read
[upgrading to 0.8.0](../upgrading/0.8.0.md). This page is about checking and converting a bucket.

Every release reads what the ones before it wrote, back to v0.1.0, so an upgrade needs no migration to keep
working. The module `s3db::compat` is for what an upgrade leaves to do: work an older release left halfway,
formats that are still read but weaker than the current ones, and leftovers nothing reads any more.

1. Stop the processes of the older release, sweeps included. They can't read what this one writes with
   AES-256-GCM, they don't see the lock this one takes on a key over 187 bytes nor the tombstones it stores (their
   `restore` finds nothing to restore), and their `gc::sweep` takes the
   times and records this one keeps for something else (it can prune an archived version at once, or record a
   pending delete as done). Once this one has written to a bucket of the `redb` engine, they can't write to it at all:
   see [what its first write does](configuration-and-backends.md#a-redb-bucket-of-an-older-release).
2. A bucket created by v0.3.0 or older: keep a copy of `.conf/encryption.json` and run
   `s3db-inspect migrate-bootstrap --apply`. Nothing else is rewritten.
3. `compat::check(&backend, Some(&cipher), &CheckOptions::default())`, or `s3db-inspect compat check`. It writes
   nothing, and says which releases wrote each kind of record and object in the bucket (also when several did)
   and what each asks for:

   | Severity | Meaning |
   |---|---|
   | `Blocker` | `apply` rewrites nothing while it is there: an unfinished transaction, migration or restore, records
   of a later release, a database of the new engine (`s3db::db`) |
   | `Action` | Only you can do it; the finding's `advice` says what |
   | `Optional` | A step of `apply` does it, and nothing breaks without it |
   | `Info` | The ordinary calls of this release deal with it |

   Collections under `.conf/` are checked and upgraded like any other, except under the prefixes this crate keeps
   its own records at (`.conf/backups/`, `.conf/txn/`, `.conf/txn-aborted/`, `.conf/txn-update/`,
   `.conf/txn-update-aborted/`, `.conf/txn-update-replaced/`, `.conf/wal/`, `.conf/snapshots/`,
   `.conf/snapshots-unreadable/`, `.conf/reencrypted/`, `.conf/s3-delete-probe/`): what is there can't be told from its own and is left as it is.

   If v0.6.3 or older may have been migrating a collection when it died, give that collection in
   `CheckOptions::collections` (`--collections` in the shell): see below.
4. `compat::apply(&backend, &cipher, &options)`, or `s3db-inspect compat apply`, runs the steps you choose:

   | Step | Does | Reuses |
   |---|---|---|
   | `RecoverTransactions` | Rolls back the `txn::run` batches that never finished | `txn::recover_stale` |
   | `RecoverUpdates` | Finishes or rolls back each `run_update`, also under the lock names of v0.7.x |
   `recover_stale_updates` |
   | `SettleDeletes` | Finishes the deletes that weren't confirmed, on the collections you give | `gc::sweep` |
   | `MoveTombstones` | Gives a key of its own to each tombstone at the one all the deletes of a name shared up to
   v0.7.1. Optional: they are read, swept and restored from where they are | |
   | `MoveTimes` | Not an upgrade, and only when asked: for a bucket of the `files` engine copied to another store, see
   [Copying a bucket of the `files` engine to another store](#copying-a-bucket-of-the-files-engine-to-another-store) |
   |
   | `ResealOlderFormats` | Seals again what v0.7.1 and older wrote with AES-256-GCM, and the streams of v0.6.3 and
   older. Also the writes set aside by the spool of the backend you pass (in the shell, the one in `--spool <dir>`).
   Those still queued there, and the spool files that can't be looked into, are only reported:
   `SpooledBackend::recover_pending` takes them out: it sets aside in a file what 0.8.x or older left there, see
   [the write spool](cache-and-spool.md#coming-from-08x). Then run `apply` again | the sweep of `key_rotation::reencrypt` |
   | `RemoveWalRecords` | Deletes `.conf/wal/`. Needs `allow_delete` | |
   | `HashIndexes` | Not an upgrade, and only when asked: copies the indexes you give to names made with a keyed hash.
   Deletes nothing | `copy_to_hashed` |

   The recovery steps run first; the rest are refused while a `Blocker` is left. No step keeps a cursor: a run
   that was killed or failed is resumed by running it again. What a step had to leave is in
   `ApplyReport::unmigrated`, each with its reason. Nothing is deleted without `allow_delete`.
   In the shell, `--collections p,q` names collections with entries at `<prefix>/<name>.json`, and
   `--collection <prefix>[,suffix=<suffix>][,hash-buckets=<n>]` one with another layout. A comma that is part of
   their names is written `\,`. `HashIndexes` takes
   `--index secondary:<root>/<kind>,from=<raw|base64>,known=<value>` (or `multi:`), where `known` is a value the index
   has now (`known-hex=` for the bytes of a typed key): without its entry nothing is copied. `--algorithm` must name
   what the application seals with (`x_cha_cha20_poly1305`, the default, or `aes256_gcm`): it is what `apply` writes.
   In a bucket with key rotation, `S3DB_PASSPHRASE` is the active key's passphrase and `S3DB_RETIRED_PASSPHRASES` a
   JSON object with the retired ones by key id. For one written with encryption disabled, give `--unencrypted` before
   `compat`; `hash-indexes` can't run there, and `--algorithm` applies to neither.
   `--spool <dir>`, for `check` too, names the directory of the application's spool (`spool` in its `local_dir`).
   Without it, what it holds isn't looked at. Stop the application over a minute before and use its user: a spool file
   that is in use, or changed less than a minute ago, can't be looked into. `check` reports it as
   `UnseenSpoolFiles`, and `apply` as left by `reseal`. The shell never delivers what is queued: the application does.
5. Config files: `compat::config::upgrade_tree` renames the duration keys v0.8.0 named after their unit, on the
   parsed tree of any format. `s3db-inspect compat config file.json` prints a JSON file converted.

## Copying a bucket of the `files` engine to another store

On the `files` engine two entries named, for example, `a` and `a.json/b` can't both have the record of when they were
created, or of when they expire, at the usual key. The second one's is at a hashed key instead, where only the local
engines look. Copied object by object to S3, R2 or any other store, that entry would have no creation time and **never
expire**. So, once the bucket is copied and **before anything uses the copy**, run on the copy:

```sh
s3db-inspect --config copy.json compat check                       # TimesAtHashedKeys, if there are any
s3db-inspect --config copy.json compat apply --steps move-times
```

(`Step::MoveTimes` in `compat::apply`.) The step also runs on the source before copying, but on the `files` engine it
can only move those whose place is free by then. The rest stay as they were, still work there, and are listed as left,
each with its key: for them run it on the copy. A bucket moved to the `redb` engine first (`s3db-local-migrate`) has
room for all. The source can go on being used after the step; new pairs of such names go to hashed keys again. Cut off
halfway, run it again.

If the copy was used before the step, a deadline set there stays. One cancelled there comes back, since nothing in the
copy tells it from one that `expire_due` found missing. Names with a last part over 100 bytes need none of this: every
store looks for them at both keys.

A migration that v0.6.3 or older left halfway is finished by this release only if no entry is left after its cursor.
Otherwise it is refused, because those entries may be rewritten already: check them, then finish it with that release
before upgrading (it transforms them again), or give it up with `migrate::abandon_migration`. `check` reports both as
`LegacyUnfinishedMigration`, which blocks `apply`. But one that died within its first 200 entries left no record, so
it isn't refused, and running it again transforms twice the entries it had rewritten. `check` reports entries with
different fields as `MixedEntryFields`, by itself in the collections those releases had already migrated once and in
the ones you give it. It can't find a migration that had rewritten every entry, or that kept the names of the fields.
If in doubt, use a transform that recognises a migrated entry and answers `Rewrite::Keep`. A `txn::run` it left
halfway is removed without touching its keys, which `check` lists so they can be looked at first.

Once this release has written to a bucket, don't go back: v0.7.x can't open what was sealed with AES-256-GCM
since, and a migration this release began must not be resumed by v0.7.1, which drops the newer fields of its
cursor. The module's documentation has the full table of what each release changed, and what an older release
can still read.
