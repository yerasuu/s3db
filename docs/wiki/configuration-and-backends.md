# Configuration and backends

[Wiki index](README.md)

## Drivers

| `driver` | Parameter struct | Store |
|---|---|---|
| `s3` | `S3Params` | Amazon S3 and S3-compatible servers |
| `r2` | `R2Params` | Cloudflare R2 |
| `local` | `LocalParams` | a directory on this machine |

The S3 and R2 drivers are tested against simulated behaviour, not against the real services. Try your own setup: see
[testing against your server](#testing-against-your-server).

`build_backend(&BackendConfig)` returns the bare driver. For a remote store see
[cache, spool and resilience](cache-and-spool.md).

```rust
use s3db::{BackendConfig, R2Params, S3Params, build_backend};

for text in [
    "driver = \"r2\"\nbucket = \"b\"\naccount_id = \"a\"\naccess_key_id = \"k\"\nsecret_access_key = \"s\"",
    "driver = \"s3\"\nbucket = \"b\"\nendpoint_url = \"http://localhost:9000\"\npath_style = true\nallow_insecure_http = true\naccess_key_id = \"k\"\nsecret_access_key = \"s\"",
    "driver = \"local\"\nbucket = \"/var/lib/app\"\nengine = \"redb\"",
] {
    let config: BackendConfig = toml::from_str(text)?;
    build_backend(&config)?;
}

// In code. The parameter structs are `#[non_exhaustive]`: build them with `new` and set fields.
let mut params = S3Params::new("b", "k", "s".to_string().into());
params.region = Some("eu-west-1".into());
let s3 = BackendConfig::S3(params);
let r2 = R2Params::new("b", "account", "k", "s".to_string().into());
```

### `s3` parameters

| Key | Default | Meaning |
|---|---|---|
| `bucket`, `access_key_id`, `secret_access_key` | required | |
| `region` | none (`us-east-1` is used) | |
| `endpoint_url` | none (AWS) | for another S3-compatible server |
| `path_style` | `false` | path-style addressing |
| `allow_insecure_http` | `false` | required for an `http://` endpoint |
| `max_get_bytes` | 256 MiB (268435456) | the largest object read into memory whole; 32 MiB at least |
| `max_list_bytes` | 1 GiB (1073741824) | how much memory the keys of one `list_prefix` may take; 32 MiB at least |
| `time_servers` | none | SNTP servers, `host` or `host:port`, that tell [which clock is wrong](history-ttl-gc.md#a-wrong-clock). Set one with any endpoint but AWS and R2 |
| `experimental_arbitration` | none | `"ballots"`: [an experimental mode](ballots-mode.md) for servers whose conditional writes aren't atomic |

`r2` takes `bucket`, `account_id`, `access_key_id`, `secret_access_key`, `max_get_bytes`, `max_list_bytes` and `time_servers`.
Versions up to 0.8.1 refuse a config that has `time_servers`.

`max_get_bytes` keeps a server, or anybody who can write to the bucket, from using up the memory of your process. A
`Backend::get` of a larger object fails with `ErrorKind::Refused`, also if the server gives a wrong length or none.

- It is for each read, so count with as many as you make at once.
- `get_range` takes no more than the bytes asked for, and `get_stream` and `get_stream_to` don't hold the object in memory:
  read large objects of your own with those. Writes have no such limit.
- Compacting an [LSM table](lsm-tables.md) reads its SSTables whole however large they are, since the manifest says how
  long each one is. `reencrypt` and `scan_key_usage` do depend on the limit: with a larger object in the bucket they stop
  with that error, so raise it for them.
- The `local` engines have the same limit, see [below](#local-parameters-and-engines).

`max_list_bytes` does the same for `Backend::list_prefix`, which returns all the keys under a prefix at once: a server
could list new ones for ever. Each key takes its length and 32 bytes, so by default there is room for some 8 million of
100 bytes. A longer listing fails with `ErrorKind::Refused` and is never cut short. `reencrypt` and `scan_key_usage` list
the whole bucket that way, so raise the limit for a bucket with more objects than that. `list_page` holds one page and has
no such limit, but what s3db gathers from several pages has the same one: the members of one value of a `MultiIndex`, the
names that `find_hidden` finds, the entries of earlier secrets that `clear_unhashed` compares, the collections that
[the browser](rest-browser.md) shows. So do, apart from the names, the values that `list_all`, `find_all` and
`members_with` load. The `local` engines have the same limit, see [below](#local-parameters-and-engines).
Versions up to 0.8.1 refuse a config that has it.

A listing also has to advance. A page with a key at or before one already listed, or one that isn't in ascending order,
fails with `ErrorKind::Refused`, and so do over 1000 pages in a row without keys: going on would never end, or would miss
keys. S3 and R2 list in ascending order of the bytes of the key. And every key has to start with the prefix asked for, or
the listing fails the same way: `delete_prefix`, the sweeps, `expire_due` and `gc` delete by what is listed, so with an
endpoint that ignores the prefix they would delete what isn't theirs.

Answers of `s3` and `r2` that aren't objects have a limit of their own, which can't be changed and is above anything that
S3 sends: 8 MiB and 64000 XML tags for a page of a listing or the answer to a batch delete, 1 MiB for the rest, errors
included. A longer page fails with `ErrorKind::Refused`; after a longer answer to a write or a delete it isn't known whether it was carried
out.

Every upload carries a checksum of its body, so the store turns down one that was damaged on its way (`BadDigest`),
nothing is stored, and it can be sent again: `RetryBackend` does so, and `put_stream` by itself. With `s3` it is the
CRC32 of the AWS SDK. With `r2` it is a `Content-MD5`, the one that
[Cloudflare documents](https://developers.cloudflare.com/r2/api/s3/api/) for `PutObject`, and `put_stream` reads the
file twice for it, once to compute it and once to send it. With `experimental_arbitration` uploads to `s3` have it too.
Batch deletes carry the same checksum as uploads, and nothing
is deleted if they arrive damaged.

Some servers call it `XAmzContentSHA256Mismatch` or `XAmzContentChecksumMismatch`, which is sent again as well. Others
answer `SignatureDoesNotMatch`, as to a wrong credential. An upload or a batch delete turned down for that is sent once
more by the driver, and fails if it is turned down again. `RetryBackend` doesn't repeat it then. That goes for
`experimental_arbitration` too.

A store can also take an upload, keep other bytes and say that all went well. `put_cas` and `put_stream` compare what was
sent with the ETag of the answer, which takes no other request. If it is the MD5 of something else they send it once more,
on condition that the key still has the damaged object, so that they replace nothing of anybody else. Until then others can
read it. They fail with `ErrorKind::Unconfirmed` if the second one is damaged too or gets no answer, if somebody else has
written or deleted the key meanwhile, and `put_stream` also where conditional writes can't be used. The key may have the
damaged object then: read it, and write it again over the version that is there. All this is only done where the ETag is
known to be an MD5:

| Store | What is compared |
|---|---|
| `r2` | the MD5 |
| `s3`, if the objects that the driver writes to try out conditional writes have their MD5 as ETag | the MD5 |
| any, if the answer says SSE-KMS or a key of yours | nothing: the ETag may look like an MD5 and not be one |
| `s3` with any other ETags | nothing |

Where nothing is compared, `put_stream` still checks the length with a `HEAD`, and `put_cas` takes the answer for good. An
object cut short is sent once more too, on the same condition, if the `HEAD` gives the ETag that the answer to the upload
had. Otherwise it may be somebody else's, and `put_stream` fails with `ErrorKind::Unconfirmed`.
Values that this crate seals don't open if they are damaged; anything else would be read as it is.

The one case that would be taken wrong is an endpoint that gives the small objects of that check their MD5, and others an
ETag of 32 hexadecimal digits that isn't it, without saying that they are encrypted. None is known that does.

Downloads are checked too. With `s3` the SDK compares them with the checksum that the store has of the object, if any.
With `r2` it is the MD5 in the ETag, where that is one: not for an object uploaded in parts, stored with a
`Content-Encoding` or encrypted with a key of your own, which are read without this check. A damaged download fails with
`ErrorKind::Unconfirmed`: `RetryBackend` repeats a `get`, and `get_stream` repeats it by itself, unless it writes to a
pipe or a device. `get_stream_to` can't, as the writer has the bytes by then. Neither store checks a `get_range`; what
this crate seals is authenticated when it is opened, however it was read.

### `local` parameters and engines

`bucket` is the directory. `engine` selects the on-disk format:

| Engine | Format | Notes |
|---|---|---|
| `redb` | one database file, `s3db.redb` | ACID; several processes can write; native [atomic batches](transactions.md#one-native-transaction-redb) and [range scans](queries-and-indexes.md#range-queries) |
| `files` | one file per key, plus sidecars `<key>.s3dbrev` and `<key>.s3dblock` | **deprecated, but still the default when `engine` is omitted** |

Each engine refuses a directory holding the other's data, so switching needs
[`s3db-local-migrate`](command-line-tools.md#s3db-local-migrate). Stop every writer before running it, or writes made
meanwhile can be left behind. With `engine = "redb"` several processes, and several backends in one process, can have
the directory open and write to it; write transactions take turns. A process running v0.6.3 or older has it to itself:
whichever comes second, it or this version, gets an error. That also holds between processes of this version where the
filesystem has no byte-range locks or the directory isn't writable. Reads through a cache can miss another process's
writes for its TTL.
`engine = "redb"` doesn't refuse a directory holding unrelated files: it creates its database next to them and never
shows them. That is also what it takes data of the `files` engine for if all that tells it apart is missing, as in a
directory copied without the version counters (`<key>.s3dbrev`), the lock files (`<key>.s3dblock`) and
`.conf/encryption.json`: it opens as an empty bucket, with the files left as they were. A directory without `redb` data
that has, at any depth, a symbolic link to a directory or to nothing is refused with `ErrorKind::Config`, as objects of
the `files` engine could be behind it. Take the link out to start a new bucket there. The directory itself and
`s3db.redb` may be links, and once the bucket has data nothing is looked for.

No key can name a file whose name isn't UTF-8, such as one that a copy left with its name in another encoding. With
`engine = "files"` a listing that comes to one fails with `ErrorKind::Refused` and the path of the file, instead of
leaving it out or showing it under the name of another key. Rename it, or move it out of the bucket.

`files` follows no symbolic link inside its bucket, though the bucket directory itself may be one. A call on a key that
comes to a link (the object, a sidecar or a directory above it) fails with `ErrorKind::Config`, and so does a listing
that reaches one, instead of leaving out what is behind it. To put part of a bucket on another disk, bind mount a
directory there.

`redb_cache_bytes` limits the memory in which the `redb` engine keeps pages of its database: 64 MiB if not set, for each
backend that is open. The system caches the file as well, so a higher limit helps little; where memory is short, a lower
one costs little. A write can go beyond it by its own size. Versions up to 0.8.1 refuse a config that has it.

`max_get_bytes` limits how large an object is read into memory whole, as for [`s3`](#s3-parameters): 256 MiB if
not set, 32 MiB at least, `ErrorKind::Refused` for a larger one. Versions up to 0.8.1 refuse a config that has it.

- `files` streams an object without holding it in memory, so `put_stream`, `get_stream` and `get_stream_to` have no
  limit there.
- `redb` can't: it holds the whole object in memory, so there the limit is for those three as well. And it is for all
  the objects of one [range scan](queries-and-indexes.md#range-queries) together. An object over it is refused without
  being read, and a listing reads none.
- With `redb`, `get_range`, and replacing or deleting an object, still read all of it, whatever its size.
- `s3db-local-migrate` moves objects of any size. Raise the limit to read those over it afterwards.

`max_list_bytes` limits how much memory the keys of one listing may take, as for [`s3`](#s3-parameters) and with the same
exceptions: 1 GiB if not set, 32 MiB at least, `ErrorKind::Refused` for a longer one. `s3db-local-migrate` and
`s3db-inspect` list a directory given by its path whatever it takes. Versions up to 0.8.1 refuse a config that has it.

Neither engine is for a directory shared between machines (NFS and the like).

#### A `redb` bucket of an older release

`redb` only tells how long an object is once it has read it whole, so since 0.9.0 the lengths are also in a table of
their own. A bucket of an older release opens as it is, and the first write to it records them all:

- **That write takes as long as reading the whole database once**, as each listing did until then, and the writes of
  other processes wait for it. It holds one object in memory at a time. Killed halfway, the next write begins again.
- **From then on 0.7.x and 0.8.x can read the bucket but not write to it**: they fail with an error that says
  `s3db_etag_floor` is of another type. They would leave the wrong length of what they replace. So stop them all first, git
  hooks and sweeps included. To go back, copy the objects with the older release into a new directory.
- Don't let 0.6.3 or older write to it at all: nothing stops them, and the lengths can then be wrong. They
  are recorded again if there are more or fewer objects than lengths, and not if one was only replaced.
- Until that first write, listings read every object, and one over `max_get_bytes` is read whole before it is refused.
- An object of 1 MiB or more that an older release wrote may share its page with small ones, and is read along with them
  until it is written again.

#### File systems

A write is confirmed once it is on disk, its name included, which takes syncing directories as well as files. Use a
local file system that does both, such as ext4, XFS or Btrfs. This also goes for the directories of the
[write spool](cache-and-spool.md#write-spool) and of the log of [LSM tables](lsm-tables.md).

- **One that refuses to sync a directory**, as SMB shares can, could lose files after a power loss, even those of
  confirmed writes, so nothing is written there. Every write and delete fails with `ErrorKind::Config` before it changes
  anything, and so do queueing a write and opening an LSM table for writing. What is stored can still be read, with a
  warning in the log, "the file system refuses to sync a directory", whose path is in the debug log of `s3db::detail`,
  since it can have parts of a key. Move the directory to another file system, with every process that uses it stopped.
  - `s3db-local-migrate` writes in the bucket's own directory, so move that first.
  - A bucket mounted, or reached by a link, below a directory of such a file system does take writes, with the warning:
    only the mount point or the link is at risk.
- **One that takes the sync and does nothing**, as some FUSE file systems and disks do, can't be told apart. There is no
  warning.

#### When the disk is full or fails

With `engine = "redb"`, a call whose read or write of `s3db.redb` fails returns the error, and so do those under way at
that moment. The next call opens the database again, so the backend works as soon as the disk does, with nothing to
restart. On a full disk what is stored can usually be read meanwhile.

- **`ErrorKind::Unconfirmed` from a write or a conditional delete** means that it failed while it was being committed: it
  is stored whole, or not at all. Read the key to know. After any other error, nothing was written. `delete` and
  `delete_many` count what failed as not confirmed.
- **If `s3db.redb` is gone when it is to be opened again, or is another file**, as when its disk was unmounted, every
  call fails with `ErrorKind::Config` and nothing is created. Put it back, or make a new backend to use what is there.

### Version counters of the `files` engine

With `engine = "files"` the version of each object is a number in a file next to it, `<key>.s3dbrev`. An object whose
number is damaged can't be read or replaced: the error is an `ErrorKind::Corrupt`. The passes over many objects report
it and go on with the rest, and none takes it for done: `reencrypt` and `scan_key_usage` have it in `unreadable`, so
`forget_key` refuses; `compat::check` has it in `UnreadableRecords` if it is one of this crate's records, and
`compat::apply` in `ApplyReport::unmigrated`; `gc::sweep` and `MaintenanceScanner::run` prune nothing of that entry and
have it in `GcReport::unreadable`, `reindex` in `ReindexReport::unreadable`, and `Blob::sweep_all_orphan_parts` leaves
the parts of that blob and has it in `SweepReport::unreadable`. Those four calls return `Ok` then: check
`is_complete()` of what they return. A migration stops there and is resumed by running it again, and a backup isn't
made without it. To repair it, call `LocalBackend::repair_counters`, or run `s3db-inspect --local <dir> repair-counters
--apply`. It gives a version that no etag from before has to each object whose number is damaged or missing, repairs
the bucket's own record (`.s3db-etag-floor.s3dbrev`) and reports what it did. It changes no object, others can go on
using the bucket, and it never runs by itself. `check_counters`, or the command without `--apply`, only looks. The one
thing it can't rule out is a version given while the clock was ahead, if the clock was set back since and nothing in
the bucket shows that version. A delete of that object that wasn't confirmed has to be made again. If the object
doesn't matter, `Backend::delete` removes it.

What the crate keeps about an entry doesn't stop it from being replaced or deleted when its number is damaged. Without
the creation time, the version archived doesn't have it. If that very value was archived already, by a write that
didn't land, that copy stays as it is: `get_version` and `restore` fail with `ErrorKind::Corrupt` until
`repair_counters` is run. A copy that holds another value, or can't be opened, does stop it, and nothing is lost.

A number above 2^62, which no clock gives, is damage too, with either engine. Its object can be read, replaced and
deleted, and the next write gives it a number of the clock's again. `repair_counters` does so without a write.

An object without that file, as in a directory copied without them, is read, replaced and deleted like any other. Its
etag is `unnumbered-` and a hash of its content until the next write gives it a number again. Only a delete of it that
wasn't confirmed before the number was lost is left undone, since nothing tells whether it was for this version, not
even once `repair_counters`, a number written by hand or `s3db-local-migrate` has taken the place of the lost one:
`gc::sweep` counts it in `tombstones_in_doubt`, and `reencrypt` skips the entry as `PendingDelete`. Delete it again if
it is to go; `GcReport::tombstones_in_doubt` says what to do if it is to stay.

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
- Whoever writes needs to write and delete under `.conf/s3-delete-probe/`: see [Conditional writes](#conditional-writes).
- Keys of at most 1024 bytes; keys with characters XML 1.0 can't carry are refused.
- `put_stream` uploads with one `PutObject`, so it stops at 5 GiB. It asks what is there first, with one `HEAD`, and uploads
  on condition that it hasn't changed. If others write the key meanwhile it uploads again, so it still replaces whatever
  is there.

### R2

- One write per second to the same key (answers `429`, which the resilience stack retries).
- Conditional `DELETE` is not listed as supported by Cloudflare: see below.

### MinIO and RustFS (through `s3`)

- MinIO ignores `If-Match` on `DELETE` (seen on RELEASE.2025-10-15); RustFS 1.1.0 honoured it when tried.

Both take fewer keys than S3: at most 255 bytes between two slashes. s3db allows longer names, so a write under such
a key fails with `ErrorKind::Refused`: in a `Collection`, for instance, when the last part of the name is over 250
bytes, since `.json` follows it. The same goes for an index value that ends its key, over 250 bytes under
`Segment::Raw` or 187 under `Segment::Base64`. One queued with `enqueue` is set aside in `rejected` once the server refuses it (see
[the write spool](cache-and-spool.md#write-spool)). RustFS also turns down empty, `.`
and `..` parts and some control characters.

Some MinIO versions turn down a write to a key that other objects lie below (`par` next to `par/kid`) with
`XMinioObjectExistsAsDirectory`, as a `409` or, newer versions, a `400`. It fails with `ErrorKind::Refused` and isn't
retried. One queued with `enqueue` stays queued, and lands on a later `recover_pending` once those objects are deleted.

The other way round, some MinIO versions turn down a write below an object (`par/kid` next to `par`) with
`400 XMinioParentIsObject`. It fails in the same way, and lands once `par` is deleted.

**MinIO doesn't list a key that lies below another object's key**, although it stores it and reads it back
(RELEASE.2025-09-07, with one drive and with four). With `par.json` and `par.json/kid.json` in a bucket, whichever is
written first, every listing leaves out the second. Whatever goes by listings then misses that entry: backups,
migrations and `reencrypt`, after which `forget_key` used to drop the key it still needs. So on a store that does this:

- **Creating such an entry is refused** (`ErrorKind::Refused`, nothing written): one whose name has a part before a `/`
  that ends in `.json`, or in the suffix of its collection, such as `par.json/kid`, whether `par` exists or not. That
  covers `Collection`, `Entity`, `Blob`, the members of a `MultiIndex`, `txn::run`, `run_update` and restores, and also
  a collection or blob prefix with such a part other than its first, such as `notes/par.json`. Entries already stored
  can be read, overwritten and deleted, but not restored after that. A backup kept there has such names under the hash
  of the name.
- **So is a new claim or member of an index** whose root has such a part other than its first, or whose kind has one
  (since 0.8.1). The indexed value doesn't matter. `copy_to_hashed`, `rehash` and rebalances of that index are refused
  too, since they go by listings. Claims already stored can be read, replaced and released. To move it, `reindex` into
  one with another root.
- **`ShardedIndex::complete_rebalance` is refused** while there is an object at the key of an old shard's directory, such
  as `users.index/email/0`, or [the marker](#conditional-deletes) of a deleted one, which reads as absent: the claims of
  that shard aren't listed. The rebalance stays in flight and every claim can be found. Delete the object with
  `Backend::delete`, which removes a marker too, and complete it again.
- **`ShardedIndex::clear_unhashed` keeps the epoch record**, in `skipped`, while a shard may have claims that aren't
  listed, for the same reason.
- **A `ShardedIndex` without an epoch record takes no new claims** while an object at its directory, such as
  `users.index/email`, or at that of a shard keeps its claims out of the listings (`ErrorKind::Refused`): it may have been
  rebalanced and have lost the record. `begin_rebalance`, `rehash` and `clear_unhashed` are refused too. A value that is
  claimed resolves and can be released or, if it is where only a rebalance puts it, fails with `ErrorKind::Corrupt`.
  Delete the object, and restore the record if it was lost.
- **`copy_to_hashed` and `rehash` of any index are refused** (`ErrorKind::Refused`), also halfway, if some of the
  entries they go over aren't listed because of an object at the key of the directory they are in, such as
  `users.index/email`, or the marker of a deleted one. Nothing is deleted, and what was copied stays copied. Delete the
  object and run it again. The step `HashIndexes` of `compat::apply` ends as `Failed` then.
- **`reindex` is refused too** if entries of the collection aren't listed, for the same reason: an object at `users`, for
  the collection `users`. What it had indexed stays.
- **`migrate_entries` and `migrate_history` are refused too**, also halfway, if entries or archived versions aren't
  listed because of an object, or the marker of a deleted one, at `users` or at `users/.history`. The migration isn't
  recorded as applied: delete the object with `Backend::delete` and run it again, and it goes on from where it was.
- **`IndexHasher::get_or_create` creates no secret in a bucket that already holds objects**, besides its encryption
  config: there may be hashed entries that aren't listed, of a secret that was lost. Put the last copy back or, if no
  index was ever hashed there, call `get_or_create_unchecked`. `begin_rehash` takes a generation up to 16 million
  higher, at random, so as not to get the one of such entries.
- **To see that a directory of an index, or of a collection for `reindex` and migrations, is listed whole**, s3db writes
  a small object in it whose name begins with `U+10FFFD` and `s3db-listing-witness-`, and removes it. One left by a process that died is ignored, and safe to delete.
- **`copy_to_hashed` and `rehash` of a `MultiIndex`** are also refused, with nothing copied, if a member they would copy
  has such a name, `a.json/b` (since 0.8.1): add it under another one and remove it first. One that is hidden already
  they can't see, so they log a warning. Look for those as below before `clear_unhashed` or `complete_rehash`.
- **A new LSM table** with such a root is refused too (since 0.8.1). One with a manifest or a lease in the bucket opens
  and is written as before; `Table::read_log` returns the rows of one that was never flushed.
- **A key given to `TxnOp::create` or `UpdateOp::create`** is judged without knowing its collection: refused if a part
  before a `/` ends in `.json` or, since 0.8.1 and not counting the first part, has the extension of the key itself
  (`plain/par.cfg/kid.cfg`). An extension without letters doesn't count (`v1.0/v2.0`). For a suffix such as
  `/config.toml` that also refuses names like `a.toml`, which hide nothing: `Entity::create_op` takes them.
- **`forget_key` always refuses**, since nothing can tell whether there is a hidden entry from before. `reencrypt`,
  backups, migrations and `scan_key_usage` log a warning. To drop a key:
  1. Run `scan_key_usage` for the whole bucket (`""`). It also finds a database of `s3db::db` that is hidden by an object
     right at its root. If the object is at one of its directories, as `app/main/log`, that directory is in `unreadable`,
     ending in `/`.
  2. **If your application has such databases, run it again for each one, with its root and a `/` as the prefix**, such as
     `app/main/`. With an object at `app`, that database is in no other listing, and nothing can find it without its
     name. The error of `forget_key` names one only if it found it.
  3. If a database needs the key, or an object of one is in `unreadable`, **stop and keep the retired passphrase**.
     `reencrypt` refuses such a bucket, and without the key the database is lost for good.
  4. Otherwise go on once nothing needs the key: look for hidden entries as below, and call `forget_key_unchecked`.

`s3` and `r2` find out once per backend, the first time such a name is created, or one of those calls is made: they
write two small objects under `.conf/s3-delete-probe/`, list them and remove them, five requests in all. If that fails,
so does the creation or `forget_key`. AWS S3 and RustFS list both keys, and nothing changes there.

#### Looking for hidden entries

`s3db-inspect hidden`, or `Collection::find_hidden` (since 0.8.1), looks through one collection. It reads and lists,
and writes and deletes nothing. It reports:

- **hidden** entries: stored, and left out of listings;
- entries **at risk**: listed now, and hidden as soon as there is an object at one of the keys it gives. A
  `par.json/kid` from an earlier version is one: creating `par` isn't refused, and hides it.

```sh
s3db-inspect --config s3.json hidden notes --probe --name par.json/kid
```

**Finding nothing doesn't mean that there is nothing.** MinIO shows a hidden object only to whoever asks for its exact
key: listing `notes/par.json/` gives nothing either. So the check tries the names you give (`--name`), and those in the
keys of archived versions, creation times, deadlines and blob parts that are still listed. An entry never overwritten
usually has none of those. The result is therefore never clean on a store that hides keys (`is_clean()` is `false`, and
the command says `NOT CONCLUSIVE` and exits with 2, or with 1 if it found any). The entries at risk are complete: run it
before creating names that other entries may be below of.

It doesn't find out by itself whether the store hides keys, because on `s3` and `r2` that takes writing: give it the
answer of `Backend::hides_nested_keys`, or use `--probe`, which writes a few small objects under
`.conf/s3-delete-probe/` and removes them. If the answer is no, there is nothing to check. Without it, the result isn't
conclusive on any `s3` or `r2` bucket.

Only MinIO's disks tell all the entries that are hidden. This prints their keys; give it the directory of the bucket on
every drive:

```sh
find /mnt/drive*/my-bucket -name xl.meta -printf '%P\n' | sed 's|/xl.meta$||' | sort -u |
  awk '{ seen[$0] } END { for (key in seen) { above = key
    while (sub("/[^/]*$", "", above)) if (above in seen) { print key; break } } }'
```

Read each one with the name it has, write it under another, and delete it, all before a key is forgotten.

**Not covered**, so take care of these yourself:

- **`Backend::put_cas`, `put_json` and `WriteCoalescer` can create keys that the store hides.** They take any key and
  refuse none for this. Don't put one below `<another key>/`.
- A key given to `TxnOp::create` or `UpdateOp::create` for a collection whose suffix is empty or has no dot.
- An entry `par` isn't refused where a `par.json/kid` from an earlier version is, which it hides: that would take a
  listing for each entry created. Look for those at risk, as above, and store them under another name first.

- **`clear_unhashed` counts in `unconfirmed`** each directory of the index with old entries that the store stopped
  listing while it ran. Delete the object above them and run it again.

**Known limits.** Each takes an unusual bucket. On such a store, don't create an object of your own at, or above, a
directory of an index.

- `ShardedIndex::resolve` gives `None`, and no error, for the values of a rebalanced index that lost its epoch record, if
  a deleted object left [a marker](#conditional-deletes) at the index's directory: it reads as absent, and a read
  doesn't write to find out. `claim_once` and `release` do, and fail.
- `clear_unhashed` doesn't see old entries that were hidden before it began by a member's own key (`a.json/b` next to
  `a`), for which it logs a warning, or by such a marker at the directory of one value or, without an epoch record, of
  a shard. It can report that it is complete with those left. None is deleted wrongly.
- `copy_to_hashed` and `rehash` of a `MultiIndex` don't see members hidden before they began by another member's key
  (`a.json/b` next to `a`), or by such a marker at the directory of one value, unless it is the known one. They log a
  warning, and can report that they are complete without those. Nothing the store answers tells of them: look for them
  on MinIO's disks, as above, before `clear_unhashed` or `complete_rehash`.
- `reindex` only logs a warning, and can report that it is complete, for entries hidden by another one, or by an object or
  a marker at a directory within the collection, and for any in a collection whose suffix has no dot.
- `reencrypt`, and the steps of `compat::apply` other than `HashIndexes`, can end as complete without the objects that
  aren't listed, whatever hides them, and all but `RemoveWalRecords` and the two that recover transactions log a warning.
  They record nothing: delete the object that hides the others and run them again.
- `migrate_entries` too only logs a warning, and can record the migration as applied, for entries hidden by another one, or
  by an object or a marker at a directory within the collection. They keep the old shape and are read as the new one.
  Look for them as above before migrating. In a collection whose suffix has no dot, it doesn't notice an object at the
  collection's directory that is created and deleted again while the last entries are listed.

Since 0.8.1 these ask for the exact key, so a hidden entry isn't taken for a missing one: `object_exists`,
`list_deleted_names`, `forget_deleted_history`, and `restore_collection` and `restore_blobs` with `OnExisting::Refuse`.
The two restores can't notice a hidden entry or blob that the backup doesn't have, and leave it alone. With 0.8.0 on
such a store, don't remove the history of what `list_deleted_names` gives without reading each entry first.

### `redb` engine

- A write whose future is dropped, as by a timeout, is stored whole or not at all, and never after a write that begins
  later: if it was still waiting for its turn, it changes nothing. Up to 0.8.1 it could still be done then, and undo the
  later one. A read right after the drop can still come before it is stored, so write the key again on condition of the
  etag that you read.
- A dropped `bulk_load_*` or `migrate_files` stops at the next object and stores none, unless it had them all.

### `files` engine

- A path is a file or a directory, so keys `a` and `a/b` can't both exist.
- Path components are limited by the filesystem (usually 255 bytes).
- Versions are kept in `<key>.s3dbrev`: see [version counters](#version-counters-of-the-files-engine).
- A write whose future is dropped, or whose process dies, is stored whole or not at all. In the second case the old
  value may have a new etag: a `put_cas` with the one from before is then a `Cas::Conflict`, so read again.
- If a write or delete dies, or fails, before its directory is synced, the next call on that key syncs it before it
  answers, and fails if that can't be done. So what is read isn't lost with the power afterwards. Other reads don't
  sync. A listing does the same for the objects it gives, but one that such a delete removed is missing from it
  although a power loss can still bring it back. What a process of release 0.8.1 or older leaves that way isn't noticed.

## Conditional writes

s3db keeps writers from overwriting each other with `If-None-Match: *` and `If-Match` on `PUT`. AWS S3 and R2 document
both. A server that ignores them answers as if the condition had been met, and data is lost without a sign. So it is on
one that checks them only against writes that are over: of several made at the same time it accepts all and keeps one.
MEGA S4 was [measured](../measurements-s3.md) to do that with both headers, and **s3db 0.8.1 and earlier lose data on
such a server** when writers meet at a key.

The `s3`/`r2` drivers check both on the first conditional write or `put_stream` of each backend. They create a small object under
`.conf/s3-delete-probe/`, try to create it again and to replace it under a wrong etag; then four writers at once try to
create another object, and four to replace the first one. Both objects are removed. That is 17 requests (11 `PUT`, 4
`HEAD`, 2 `DELETE`), about eight round trips, once per backend; writes that come meanwhile wait for it. One `GET` before
them looks for `.conf/s3-arbitration.json`, the mark of a bucket that is written in
[another way](../s3db-slot-arbitration.md), which fails with `ErrorKind::Config`.

- **If either attempt is accepted, or more than one of the four writers**, every conditional write of that backend
  fails with `ErrorKind::Refused` and writes nothing. No setting goes on with these conditions regardless. Use a server,
  or a version of it, that supports both headers, and build the backend again, or see
  [the experimental ballots mode](ballots-mode.md). The error says which header it was, and whether it was ignored or
  only failed for writes made at the same time. Reads, listings, plain deletes and `put_stream` work as before, the last
  one without a condition.
- **If the check itself fails** (no answer to one of its writes, denied access), so does that write, and the next one
  checks again.
- **The credentials of whoever writes need write access to that prefix**, however few others they are limited to. Without
  delete access the check still works, but leaves two small objects there for each backend that writes. A process that
  dies halfway leaves them too. All of them are safe to delete, and `reencrypt` and `forget_key` pass over them.
- Read-only users are never asked for anything: reading and listing don't check.
- A write queued with [`enqueue`](cache-and-spool.md#write-spool) stays there while the server is refused, and is delivered
  once the same endpoint supports the headers.
- If the server answers `429` (R2 takes one write per second to a key) or `409`, the check waits a second and asks
  again, so the first write can take a few seconds. For a writer that lost to another one, either is a right answer.
- The check covers the drivers of this crate. A `Backend` of your own has to give `put_cas` those semantics itself.

What it can't see: a server that only seldom accepts two writes at the same time, or only through different machines of
its own, and several servers behind one endpoint that differ.

## Requests without an answer

A request that times out, or whose connection breaks, may still be on its way: S3 and R2 can carry it out up to 31 minutes
later, over whatever the key has by then. That is so even if the call returned `Ok`, because another attempt was
answered. A conditional write does no harm like that. For the rest, the `s3`/`r2` drivers remember the keys and keep
what comes next from being undone:

| Got no answer | Until it can't land any more, through the same backend or [one that shares its spool directory](#requests-of-other-processes) |
|---|---|
| `delete`, `delete_many` | **Writes of those keys are refused**: `put_cas`, `put_stream` and all that uses them. Deleting them again works |
| `put_cas` that creates a key | Nothing is refused. A delete of the key leaves [a marker](#conditional-deletes), on any endpoint, so that the creation finds it taken. So does removing an entry, a blob or a claim that isn't there yet (`clear_expiry` leaves a record that says that there is no deadline), and removing all that is under a prefix, as `delete_prefix` and `delete_backup` do, and emptying the old layout of an index (`clear_unhashed`, `complete_rebalance`) |
| The same, over the marker of a deleted object | A conditional delete is refused where it could only leave a marker (R2, MinIO). `delete` and what removes by prefix work |
| `put_cas` that replaces a version, `delete_cas` | Nothing |
| `put_stream` | The same as a `put_cas`, as it goes with a condition too. On an endpoint that doesn't honour those, every write and delete of the key is refused |
| A commit of `s3db::db` | Nothing, but `Database::destroy_leaving_nothing` is refused |
| Any write | `forget_key` is refused: the write may be sealed under the key |

- What is refused fails with `ErrorKind::Conflict`, and nothing is sent. The error has the key, the reason and the seconds
  left. If one key of a `delete_many` is refused, none is deleted. Reads and other keys always go on.
- **This affects availability after network errors.** A key that was deleted with `delete` while the network failed can
  stay without a value for up to 31 minutes. For a key that is soon written again, delete with
  `delete_object_cas`, as the entries of a `Collection` are: it never keeps anybody from writing.
  The releases of `SecondaryIndex` and `ShardedIndex` go that way too, and so does `MultiIndex::remove` where the endpoint has
  conditional deletes. Where it doesn't (R2, MinIO), a member whose removal got no answer can't be added again meanwhile:
  deleting it on condition would leave a marker for each member ever removed. `release` and `remove` are still plain
  deletes if there was nothing to delete, or if somebody wrote the claim or the member at that moment.
- Only when it isn't known what became of the request. If there was no connection (a name that doesn't resolve, a refused
  or timed out connection), if the store answered with an error, or if an upload broke before its end, nothing is
  remembered. A `502`, a `504` or a `520` to `524` is of a proxy that got no answer either, so it counts as none.
- A call dropped before its answer counts as one without.
- The keys take 64 MiB of memory at most, over a hundred thousand of them. With no room, `delete`, `delete_many` and a
  `put_stream` without a condition fail with `ErrorKind::Overloaded` before they are sent. No key is ever forgotten.
- A condition goes by the etag. Where that is a hash of the body, as on S3, the very same bytes written again are the
  same version, and a late replacement or conditional delete can still take them. Sealed objects never repeat.

### Requests of other processes

Processes on one machine know of each other's requests without an answer, and a restarted process of those from before,
if they share the directory of the [spool](cache-and-spool.md#write-spool): the same `local_dir` in
`build_resilient_backend`, or the same directory in `SpooledBackend::new`. There is nothing to turn on.

- The keys are noted in `<local_dir>/spool/unanswered`, in files that only their owner can read. The directory is only
  there while there are any: while requests get their answers nothing is written, and a write or a delete only takes a
  look that finds no directory. Once nothing noted in it can land any more, the next write or delete removes it.
- For other processes a key is kept for up to 32 minutes instead of 31. A clock that is set forward doesn't end that
  early while the machine is running.
- If the directory can't be written, there is a warning and only that backend object knows, as without a spool.
- Don't delete it by hand unless you know that none of those requests can land any more.

**What nobody knows of:**

- Requests of a process that was killed (`SIGKILL`, out of memory, `std::process::exit`, or a `SIGTERM` that nothing
  handles) while they were on their way. When its runtime is shut down, those that it cuts off are noted. So handle the
  signal and return from `main`.
- Requests of other machines, of containers that don't share the directory, and of a backend without a spool or with
  another directory. Also those under a decorator of your own that doesn't forward `max_list_bytes`: of these, only the
  ones cut off by a shutdown are known.
- What was noted in the instant before a power cut, or by a process of another user, whose files can't be read.

In those cases, after a network failure or a crash, wait 31 minutes before writing from there the keys that were being
deleted, or deleting those that were being created.

## Conditional deletes

`delete` of an entry or blob is "archive, then delete only if unchanged". The `s3`/`r2` drivers check once per backend
whether the endpoint honours `If-Match` on `DELETE`, on the first delete that needs it. They create a small object under
`.conf/s3-delete-probe/` and try to delete it under a wrong etag. If that is refused, two deletes and two writes at once
compete for the object under its etag, and then for a second one: only one of the four can be right. The objects are
removed, so the credentials should have access to that prefix. That is 21 requests (6 `PUT`, 8 `HEAD`, 7 `DELETE`), or 3
if the wrong etag isn't refused; other conditional deletes wait meanwhile. A race that shows nothing, such as one
answered with `429`, is held again after a second, four in all at most.

The races are there because a server may compare the etag when the request arrives and not again when it removes the
object. It would then delete a version stored in between, whose writer was told that it was there. A server that
carries out a delete and a write of the same version is used as one without conditional deletes, with a warning in the
log.

**The races are a sample, not a proof.** They can't see a server that only seldom does that, or only under load,
through different machines of its own or with larger objects, nor several servers behind one endpoint that differ. If
such a server passes, a write that meets a delete of the same key can still be lost.

AWS S3 general purpose buckets document the condition. Where the check fails:

- What the crate deletes at a key that is used again is replaced, with `If-Match`, by a **marker**: the 20 bytes
  `s3db deleted object` and a newline. That covers entries and blobs (`delete`, `expire_due`, `gc::sweep`), the keys of
  a failed `txn::run`, the locks of `run_update`, the cursor of a finished `restore_collection` and index claims, moved ones
  and those of `release` included. So a write
  that lands meanwhile is never deleted unseen, but for one that `SecondaryIndex::release` meets, which frees the value
  whoever has it. The members of a `MultiIndex` get no marker: there `remove` is a plain delete. The `s3`/`r2` drivers take a marker for no object: reads don't find it, listings leave it
  out and a create replaces it.
- A direct call to `Backend::delete_cas` returns an error and deletes nothing. For your own raw keys use
  `delete_object_cas(backend, key, &etag)`: it deletes on condition where the endpoint can and leaves a marker where it
  can't. It goes through every decorator of this crate; a decorator of your own has to forward `delete_cas`, in the same
  task.
- An object of your own with exactly the body of a marker counts as absent.
- A delete that v0.7.1 or older had refused there is still owed, and the first `gc::sweep` carries it out unless the
  entry has been written since. `restore` the name before that to keep it; `list_tombstones` has it as
  `PurgeState::Pending`.
- The record of when a version was archived is replaced by a marker too where a restore could be writing another over
  it: in `forget_history_version` and `forget_deleted_history`, and in `gc::sweep` if a sweep had to date the version
  itself or the record is damaged.
- `gc::sweep` removes any other of those records with a plain delete, or the history of an entry that is often replaced
  would never stop growing. If a restore brings the version back at that moment, the sweep puts back the time it had
  read. Two things can still be lost: that time, if the process dies before putting it back, and what a newer version of
  s3db wrote in the record meanwhile. So don't restore a backup, nor run a newer version, while an older one sweeps.
- What markers cost:
  - They stay until their key is created or deleted again, or all under a prefix is, as with `delete_prefix`: one small object for each entry deleted, each key released, each
    archived version removed with `forget_history_version` or `forget_deleted_history`, and a lock for every key ever
    given to `run_update`. Such a delete is a `PUT`, and creating over a marker takes two `PUT`s and
    a `HEAD`.
  - A listing still goes through them. With endpoints whose etags aren't the MD5 of the body it also takes a `HEAD` and
    a `GET` for each.
  - On MinIO, one at `a` keeps `a/b` out of listings, as an object there does, and no listing can tell. This crate
    creates no entry, blob or index member below another's key there, so it only happens to keys of your own and to what
    old versions stored. `Backend::delete` takes the marker away: only call it while nobody can be writing `a`.
  - s3db 0.7.x reads a marker as a damaged object, and other tools list it. To clean up, stop every process that uses
    the bucket and delete the objects with exactly that body.

Where the check passes, as on AWS S3, a marker is only left if a creation of the key [got no answer](#requests-without-an-answer),
or if the credentials can't finish the check. Those go away by themselves, but for the last ones:

- A listing that comes across one over 31 minutes old, by the clock of the store, puts another kind of marker in its
  place: 20 bytes that begin with `s3db gone` and a newline and end in random ones. A listing that finds that one as old
  deletes it. Nothing that was sent before can land by then. Both are conditional, so whatever is written there
  meanwhile stays. While [the store's clock is wrong, or may be](history-ttl-gc.md#a-wrong-clock), they all wait.
- Only a backend object that has already written and deleted on condition does it, so one that only reads sends no writes.
  If no such backend lists the prefix, the markers stay, and do no harm. Each page of a listing sees to 32 at most, and
  waits 10 seconds at most for it.
- **s3db before 0.9 takes the second kind for a damaged object**: reading the key fails and creating it conflicts. Don't
  use older releases next to 0.9. Before going back to one, stop every process and delete the objects of 20 bytes that
  begin so.

`delete_prefix`, `MultiIndex::clear` and `delete_backup` take all markers over 31 minutes old under their prefix away, of
either kind and on any endpoint, and then what they hid on MinIO. If a marker at the directory itself (`a` for `a/`) hides
all of it there, they fail with `ErrorKind::Refused`: it isn't theirs to delete.

## Config files

`BackendConfig`, `ResilienceConfig`, `CacheConfig`, `GcConfig`, `ExpiryConfig`, `LsmMaintenanceConfig`,
`MemoryBudget` and `EncryptionMode` are all `Deserialize`, with any serde format. Durations are integers in
milliseconds under keys ending in `_ms`. A key none of these types knows is an error, not a default, and that includes
any key next to the flattened backend that your struct doesn't name.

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
max_queued_bytes = 268435456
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

## Calling from tokio's blocking threads

The local drivers, the cache, the spool, the [LSM tables](lsm-tables.md) and file transfers do part of their work in
tokio's pool of blocking threads. The calls also return if every thread of that pool is inside `Handle::block_on` on a
call to s3db: work that the pool doesn't begin within some 20 ms goes to a thread of s3db's own, of which there are 16 at
most. Each piece of work waits that long, so such calls are slow. The pool holds 512 threads by default
(`max_blocking_threads`), and it is best to leave some free: call s3db from async code, or from threads of your own that
use `block_on`.

That goes for looking up the host of an S3 or R2 endpoint, and for the files of `Cipher::seal_stream` and
`Cipher::open_stream`, too. The connections that a backend opens at once share one lookup.

A runtime of a single thread stands still once its `block_on` returns, with the calls it had halfway. The locks of the
local drivers, the cache, the spool file and the LSM tables aren't kept by such a call: work under a lock gets to its
end without the runtime, and a place in a queue is lost after half a second or so without anybody going on with the
call.

A download into a pipe that nobody opens or reads takes no thread while it waits. What still needs a free thread of the
pool are 16 pieces of work or more that can't go on by themselves, such as files on a network share that doesn't answer.

## Writing your own backend

`s3db::Backend` is an async trait (use `async_trait`): `get`, `put_cas`, `delete`, `delete_many`, `delete_cas`,
`list_prefix`, `get_range` and `as_any` are required. Streaming has provided bodies that return a permanent error.
Tag errors no retry can fix with `s3db::backend::permanent`.

`delete_cas` deletes a key only while it has the etag it is given, in one step: never as a read followed by a `delete`,
which would take what somebody writes in between. A decorator forwards it, in the same task. If your store can't do it,
return a `permanent` error, also for a key that isn't there. Nothing is deleted without a check in its place, so these
don't work there: deleting and expiring entries, releasing index claims, `txn::run` and `run_update`
([both refuse](transactions.md#stores-without-conditional-deletes) before writing anything) and ending or abandoning a restore.

A decorator should also forward `evict`, `get_uncached`,
`as_atomic`, `as_range`, `max_list_bytes` and above all `as_spool`, or [key rotation](encryption-and-key-rotation.md) will
not see the spool underneath. `list_prefix` and `list_page` must give no key that doesn't start with the prefix, whatever
the store answers, since s3db deletes what is listed. A backend of your own can't say what time its store has, so
nothing makes up there for [a wrong clock](history-ttl-gc.md#a-wrong-clock). A decorator around `s3` or `r2` lets the time
through by forwarding `max_list_bytes`, also if it makes the requests from another task. See the trait's rustdoc for the contract of each method.

### Asked once about conditional deletes

Before each `txn::run` and `run_update`, a backend of your own gets one `delete_cas` of a key that isn't there, to find out
whether it refuses. To get it only until the first answer, keep a `DeleteCasCheck` in the backend and give it:

```rust
use s3db::backend::DeleteCasCheck;

#[derive(Debug)]
struct MyBackend {
    client: Client,
    delete_cas_check: DeleteCasCheck, // DeleteCasCheck::default()
}

// In `impl Backend for MyBackend`:
fn delete_cas_check(&self) -> Option<&DeleteCasCheck> {
    Some(&self.delete_cas_check)
}
```

- Only `Cas::Conflict`, the right answer for a key that isn't there, is remembered, and for as long as that backend exists.
  After an error it is asked again.
- It has to be a field of the backend itself. Behind an `Arc`, a `Box` or a `static` it isn't used, and the backend is
  asked each time.
- **A decorator doesn't forward it**, unlike the methods above: its own `delete_cas` may refuse where that of the backend
  under it works. It keeps one of its own, or none. Around your backend, the decorators of this crate need nothing.
- Don't move it into another backend, and replace it with a new one if `delete_cas` may refuse from then on. Leave it out
  if `delete_cas` works for some keys only.

## Testing against your server

`crates/s3db/tests/real_s3.rs` runs the `s3` driver against a real S3-compatible server: conditional writes and
deletes, ranges, listings, streaming (with the `streaming` feature), a transaction, a GC sweep, and a
[database](databases.md) that several writers and its maintenance use at once. Its tests are ignored unless asked for,
and then they fail if a variable is missing. They read these and nothing else: no `AWS_*` variable or profile.

| Variable | Meaning |
|---|---|
| `S3DB_REAL_S3_ENDPOINT` | required, there is no default |
| `S3DB_REAL_S3_BUCKET` | required, an existing bucket, unversioned |
| `S3DB_REAL_S3_ACCESS_KEY_ID`, `S3DB_REAL_S3_SECRET_ACCESS_KEY` | required |
| `S3DB_REAL_S3_REGION` | optional |
| `S3DB_REAL_S3_ALLOW_HTTP` | `1` to accept an `http://` endpoint |

Requests are path-style. Each test keeps its keys below a random `s3db-test-<id>/` prefix and deletes what it wrote,
also when it fails; a run that is killed leaves them there. On a server that is [refused](#conditional-writes), the
tests that need a conditional write fail with that error, and `simultaneous_writes_have_one_winner_or_are_all_refused`
passes if every new backend is refused. The driver's own checks write and delete under
`.conf/s3-delete-probe/`, outside that prefix. Use a bucket kept for tests all the same.

With a throwaway RustFS, reachable from this machine only and gone when stopped:

```sh
podman run -d --rm --name s3db-rustfs -p 127.0.0.1:9000:9000 --tmpfs /data:mode=1777 \
  -e RUSTFS_ACCESS_KEY=s3dbtest -e RUSTFS_SECRET_KEY=s3dbtest-secret docker.io/rustfs/rustfs:latest
# Once it answers, make the bucket.
curl --fail --retry 30 --retry-all-errors --retry-delay 1 --aws-sigv4 aws:amz:us-east-1:s3 \
  --user s3dbtest:s3dbtest-secret -X PUT http://127.0.0.1:9000/s3db-test

S3DB_REAL_S3_ENDPOINT=http://127.0.0.1:9000 S3DB_REAL_S3_ALLOW_HTTP=1 S3DB_REAL_S3_BUCKET=s3db-test \
S3DB_REAL_S3_ACCESS_KEY_ID=s3dbtest S3DB_REAL_S3_SECRET_ACCESS_KEY=s3dbtest-secret \
  cargo test -p s3db --all-features --test real_s3 -- --ignored

podman stop s3db-rustfs
```

`tests/real_s3_measure.rs` takes the same variables and measures instead of checking: latencies, writers racing for
one key, one key replaced without pause and what is seen right after a write. It takes over ten minutes, thousands of
requests and a few hundred MiB, so run `--test real_s3` to leave it out. Results so far:
[measurements-s3](../measurements-s3.md).
