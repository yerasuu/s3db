# Command-line tools

[Wiki index](README.md)

The `s3db` crate ships two binaries: `cargo install s3db`, or from a checkout `cargo run -p s3db --bin <name> --`.

## `s3db-inspect`

```text
s3db-inspect (--local <dir> | --config <file.json>) [--unencrypted] <command> [args]
```

`--local` opens a `local` directory of either engine. `--config` takes a JSON `BackendConfig`. `--unencrypted` is for
a bucket written with encryption disabled.

Passphrases come only from the environment: `S3DB_PASSPHRASE` (for a keyring bucket, the active key's) and
`S3DB_RETIRED_PASSPHRASES` (JSON object, key id to passphrase).

| Command | Does | Writes |
|---|---|---|
| `ls <prefix> [limit]` | keys and sizes | no |
| `count <prefix>` | number of objects and bytes | no |
| `get <key>` | decrypt one object, print as JSON | no |
| `names <collection>` | entry names; with none, says if the prefix holds a database of `s3db::db` | no |
| `hidden <collection> [--name <name>]... [--probe]` | look for [entries that MinIO leaves out of listings](configuration-and-backends.md#looking-for-hidden-entries) | probe objects, with `--probe` |
| `schema <collection>` | migration state | no |
| `verify <prefix>` | try to decrypt everything, report failures (large streams are only listed, as is what `s3db` wrote to check how the store behaves and couldn't delete). Of a [database](databases.md) also what is missing, and that a trimmed one has two checkpoints to open from. What it didn't look at is a `SKIP`. It exits with 0 only if all was verified, with 1 if anything failed, and with 2 if nothing failed but something wasn't verified: a large stream-sealed object, anything of a newer format, what is behind a record it can't read, or a database whose checkpoints kept changing. A `SKIP` of an object that was deleted while it ran, or of a file that isn't an object, doesn't change the status. Of a database that `adopt-database` didn't end it says that, and not what it lacks | no |
| `rm <key> --yes` | delete one object | yes |
| `destroy-database <root> [--id <id>] [--leave-nothing]` | delete a whole database of `s3db::db` | with `--id` |
| `adopt-database <copy> --copied-from <root> --into <new-root>` | make a database of `s3db::db` with an id of its own out of a copy of another one | at `<new-root>` |
| `rebind <key> --from <old-key> [--apply]` | re-seal an object that was moved without re-sealing | with `--apply` |
| `migrate-bootstrap [--apply]` | rewrap the key of a very old bucket | with `--apply` |
| `repair-counters [--apply]` | `files` engine: fix damaged or missing version counters | with `--apply` |
| `clock [--set [--yes]]` | see below | no |
| `clock stored [--apply]` | see below | with `--apply` |
| `compat check`, `compat apply`, `compat config` | see below | `apply` only |

`rm` removes the raw object: it leaves no tombstone and no archive. Use `Collection::delete` from your application
for entries. It refuses an object of a database of `s3db::db`, which would be lost or open without part of its data. To
tell an entry named `FORMAT` from the object that every such database has, it opens it, which needs `S3DB_PASSPHRASE`.

`destroy-database` is [`Database::destroy`](databases.md#delete-a-database). Without `--id` it changes nothing and prints
the id of the database, which has to be given to delete it. If `<root>/FORMAT` is missing, it goes by what is left of the
log. It leaves what keeps a process that still has the database open from writing to it; `--leave-nothing`
(`Database::destroy_leaving_nothing`) deletes that too, and is only for when no process has it open. If it is cut short,
run it again.

`adopt-database` is [`Database::adopt`](backup-restore-migration.md#a-database-of-its-own-out-of-a-copy). `<copy>` is where
the objects are, and `--copied-from` the root of the database that they were copied from, which is the same one if the copy
is in another bucket. The copy is only read. If it is cut short, run it again. `verify` reports a database that isn't whole
yet as a failure of its `FORMAT`.

`rebind` refuses the objects of such a database too, by the key they are at or the one given with `--from`: sealing a
record again breaks the log for good. If its objects were moved, move all of them back to the keys they had.

```sh
S3DB_PASSPHRASE=... s3db-inspect --local ./data names users
S3DB_PASSPHRASE=... s3db-inspect --config s3.json get users/alice.json
```

### `clock`

Says [which clock is wrong](history-ttl-gc.md#a-wrong-clock), if any, for the store of `--config`. It takes no passphrase, and
every time it prints is UTC.

```sh
s3db-inspect --config s3.json clock              # exits with 0 if they agree, 1 if one is wrong, 2 if nothing tells
s3db-inspect --config s3.json clock --set        # what this machine's would be set to
s3db-inspect --config s3.json clock --set --yes  # sets it
```

`--set` sets the clock of this machine by the right time, and only if two clocks that don't depend on each other agree on it: that
of AWS or R2, or a time server of `time_servers` and another one. It refuses otherwise, and does nothing if it is the
store's that is wrong. It isn't kept in time by that: turn NTP on.

Setting it takes root with `CAP_SYS_TIME`, which a container doesn't have by default (`--cap-add SYS_TIME`), and **changes the
clock of the host and of everything on it**. Without permission it says what to run there. [On
Kubernetes](history-ttl-gc.md#containers-and-kubernetes) do it on the node.

```text
clock stored [--apply] [--allow-due] [--history-max-age-secs N] [--tombstone-purge-age-secs N]
             [--store-always-right] [--algorithm <name>]
             [--clock-behind-secs N | --clock-ahead-secs N --from T --to T [--unsaid-deadlines]]
```

Finds [the times that a wrong clock has stored](history-ttl-gc.md#times-stored-by-a-wrong-clock), and corrects those it can prove
with `--apply`. The ages go together, and 0 is for history that is never pruned. `--algorithm` is as in `compat`. It exits with
1 if a wrong time stays, and 0 if none does; what isn't proven (`NOT PROVEN`) doesn't count.

The last flags are for [a clock that you know was wrong](history-ttl-gc.md#a-clock-that-you-know-was-wrong), whose times nothing
proves: by how much, and from when to when. Times need their zone, as `2026-12-31T23:59:59Z` or `2027-01-01T00:59:59+01:00`.

### `compat`

```text
compat check [--quick] [--collections p,q] [--collection <spec>]... [--spool <dir>]
compat apply [--steps a,b] [--collections p,q] [--collection <spec>]... [--index <index>]...
             [--algorithm <name>] [--max-age-secs N] [--max-object-bytes N] [--spool <dir>] [--delete]
compat config <file.json>
```

- `check` writes nothing. `--quick` skips reading the start of every object.
- `apply` steps: `recover-transactions`, `recover-updates`, `settle-deletes`, `move-tombstones`, `move-times`,
  `reseal`, `remove-wal`, `hash-indexes`. Without `--steps`, all of them except `move-times`, `remove-wal` and
  `hash-indexes`. `remove-wal` also needs `--delete`.
- `--algorithm` must be what your application seals with: `x_cha_cha20_poly1305` (default) or `aes256_gcm`.
- `--collection <prefix>[,suffix=..][,hash-buckets=N]` describes a collection with a non-default layout.
- `--index secondary:<root>/<kind>,from=<raw|base64>,known=<value>` (or `multi:`) for `hash-indexes`.
- `config` prints a JSON config with old key names renamed; the file is not changed.

Run `s3db-inspect` without arguments for the full text. See also
[upgrading to 0.8.0](../upgrading/0.8.0.md).

## `s3db-local-migrate`

```text
s3db-local-migrate <bucket-directory> [--dry-run]
```

Copies a `files`-engine directory into `s3db.redb` in the same directory, verifies it byte for byte, and leaves the
old files untouched.

1. **Stop every writer** and keep them stopped: writes made during the run can be missed.
2. Run with `--dry-run`: it reads everything and writes nothing.
3. Run it, set `engine = "redb"`, check the application, then remove the old files yourself.

It copies one object at a time in a single write transaction: every key lands, or none. Its memory grows with the number
of keys and the size of the largest object, not with the size of the bucket. It reads each file twice, and needs disk
space for `s3db.redb` beside the old files. A run that is interrupted before the commit loads nothing: run it again.

It refuses to migrate, naming each, if the directory lists names that no object can be read under. It also stops at the
first symbolic link below the root, which the `files` engine follows none of (put what it leads to in its place), and at
the first file name that isn't UTF-8 (rename the file or move it out).

Going back to `files` loses what was written through `redb`.
