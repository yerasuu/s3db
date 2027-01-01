# Bucket layout

[Wiki index](README.md)

What the crate stores, by key. Useful for permissions, lifecycle rules, and knowing what a listing reveals. The
formats are internal: read and write them through the API. **Don't add lifecycle rules that delete objects**, and
don't copy a `files`-engine bucket elsewhere without reading the note at the end.

With encryption on, values are sealed; `.conf/encryption.json`, which holds salts and wrapped keys and is
authenticated, is not. With `EncryptionMode::Disabled` they are stored as plaintext. In the table, `<hash>` is a plain
SHA-256 of an entry name.

## Collections (`<prefix>/`)

| Key | Content |
|---|---|
| `<prefix>/<name><suffix>` | the entry (suffix `.json` by default) |
| `<prefix>/<hhhh>/<name><suffix>` | the entry, with a hash prefix |
| `<prefix>/.history/<name>/<etag>.json` | archived version |
| `<prefix>/.history/<name>/<etag>.meta.json` (or `.time`) | when it was archived |
| `<prefix>/.created/<name>.json` | creation time, and the key of the entry if it isn't `<prefix>/<name>.json` |
| `<prefix>/.deleted/.by-hash/<hash>/<order>-<random>.json` | tombstone, one per delete |
| `<prefix>/.expiry/<deadline>/.by-hash/<hash>-<id>.json` | due marker of a deadline |
| `<prefix>/.expiry-at/<name>.json` | the entry's current deadline |
| `<prefix>/.schema.json` | migration state |
| `<prefix>/.rewrites/` | records of migration rewrites |
| `<prefix>/.restore.json` | cursor of an unfinished restore |

Creation times and deadlines of names too long for the usual key are under `.by-hash/`.

## Blobs, indexes, tables

| Key | Content |
|---|---|
| `<prefix>/<name>.json` | blob manifest |
| `<prefix>/.parts/<name>/<generation>/<nnnn>` | blob part |
| `<prefix>/.parts/<name>/<generation>/mark` | how far an unfinished blob write is |
| `<root>/<kind>/<value>.json` | unique index entry |
| `<root>/<kind>/<value>/<member>.json` | multi index entry |
| `<root>/<kind>/.h1/<hash-of-value>...` (`.h1-<n>/` after a rehash) | hashed index entries |
| `<root>/<kind>/<shard>/<value>.json`, `.shard-epoch.json` | sharded index and its layout |
| `<directory of an index>/<U+10FFFD>s3db-listing-witness-<random>` | only for a moment, where the store hides nested keys: shows that a listing is whole. Also in the directories of a database that is being destroyed |
| `<table>/MANIFEST.json` | the table's live SSTables |
| `<table>/sst/<time>-<random>.sst` | SSTable |
| `<table>/WRITER-LEASE.json` | writer lease |

## Databases (`<root>/`)

Of `s3db::db`, the [engine under construction](databases.md). **Nothing here is a leftover**: deleting one of these loses
data, or lets a late write take a position that was taken. To delete a whole database, see
[databases](databases.md#delete-a-database).

| Key | Content |
|---|---|
| `<root>/FORMAT` | what the database was created with, and at which root. Rewritten only once, to say that the database was destroyed |
| `<root>/log/<16 digits>/<4 digits>` | a commit by its position in the log, or what `trim` left of it. In a database that was destroyed, the last ones only keep their position taken |
| `<root>/ckpt/<20 digits>` | checkpoint of the database after that position. `trim` keeps the last two, and opening needs one of them |
| `<root>/sst/<20 digits>-<32 hex>.sst` | rows that were flushed, or those of a batch over 64 KiB |
| `<root>/blob/` | reserved |

Each of these ends with a SHA-256 in the clear: of all the rest, or in one under `sst/` of its footer, which has those of
its blocks. So one that was damaged is found out also without encryption, by the engine and by `s3db-inspect verify`.

**An expiry rule loses rows for good here.** Objects under `sst/` are never rewritten and stay in use for as long as the
database exists, so the oldest ones expire first, and by then `trim` has dropped the commits that had the same rows.
`trim` refuses to go on once it finds one missing, but it can't bring it back.

With encryption, table names, keys and values are inside the sealed objects. How many commits there were, their sizes and
when they were stored are visible.

## The bucket's own records (`.conf/`)

| Key | Content |
|---|---|
| `.conf/encryption.json` | salts and wrapped data keys (not encrypted) |
| `.conf/index-hash.json` | secret of hashed indexes |
| `.conf/txn/`, `.conf/txn-aborted/` | `txn::run` records |
| `.conf/txn-update/` | `run_update` records and locks |
| `.conf/txn-update-aborted/` | committed values that couldn't be written; resolve by hand |
| `.conf/txn-update-replaced/` | [copies of the values](transactions.md#values-that-a-transaction-replaced) that plain writes stored and a `run_update` replaced; yours to delete |
| `.conf/snapshots/`, `.conf/snapshots-unreadable/` | read snapshot leases |
| `.conf/backups/<id>/` | backups |
| `.conf/reencrypted/` | records of `reencrypt` |
| `.conf/s3-arbitration.json`, `.s3db-ballots/`, `.s3db-ballots-data/` | only with the experimental `experimental_arbitration`, where every key is under the second one, and files are under the third while they are uploaded. What processes that died left there goes with `s3db::arbitration::sweep`: [design](../s3db-slot-arbitration.md) |
| `.conf/s3-delete-probe/` | probe objects of the `s3`/`r2` drivers: conditional writes and deletes, and listings of nested keys |

On stores without conditional deletes, an object holding just `s3db deleted object` and a newline is
[a marker](configuration-and-backends.md#conditional-deletes): its key counts as absent.

Your own collections may live under `.conf/` as long as they avoid those prefixes.

## Local directories

The `redb` engine keeps everything in `s3db.redb`. Since 0.9.0 that includes a table with the length of each object, for
listings and `max_get_bytes`, and
[older releases can read the file but not write to it](configuration-and-backends.md#a-redb-bucket-of-an-older-release).

The `files` engine uses one file per key, with `<key>.s3dbrev`
(version) and `<key>.s3dblock` (lock). The lock file is empty, except for one zero byte
while a write is under way, or after one that may not be on disk yet.

On the `files` engine, two names such as `a` and `a.json/b` can't both keep their creation time and deadline at the
usual key; one goes to a hashed key that only local engines read. After copying such a bucket to another store, and
before using the copy, run `s3db-inspect compat apply --steps move-times` on it, or those entries never expire.
