# s3db

Typed, encrypted, CAS-consistent database over S3-compatible object storage (S3, R2, or a plain local directory). A `Backend`, a passphrase, and typed values in and out is the whole surface — no daemon, no coordination service.

The module documentation (`cargo doc --open`) has the reasoning and trade-offs; this page is the map.

It is pre-1.0: a minor release may break the API or the stored format. The S3 and R2 drivers have not been tested
against the real services.

```sh
cargo add s3db anyhow toml
cargo add serde --features derive
```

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

`config_text` is TOML such as the example under [Backends](#backends). This snippet reads only the backend and uses
the default encryption.

## Backends

| `driver` | Params |
|---|---|
| `s3` | `S3Params { bucket, region, endpoint_url, access_key_id, secret_access_key, path_style, allow_insecure_http, allow_unconditional_delete }` |
| `r2` | `R2Params { bucket, account_id, access_key_id, secret_access_key, allow_unconditional_delete }` |
| `local` | `LocalParams { bucket, engine }` — a filesystem directory, `engine = "redb"` (single file, real ACID CAS, shareable between processes) or `"files"`, deprecated but still the default when omitted |

`s3` and `r2` check once per backend, on the first `Backend::delete_cas`, that the endpoint honours `If-Match` on `DELETE`. They write, and then remove, one small object under `.conf/s3-delete-probe/`, so the credentials need access to that prefix. Where the endpoint doesn't, `delete_cas` returns an error instead of deleting unconditionally, and so does what depends on it: `Collection::delete`, `Blob::delete`, `expire_due` and `ShardedIndex::begin_rebalance`, which doesn't start what `complete_rebalance` couldn't finish. Transaction rollback works there, with a small window: see [Transactions](#transactions). Cloudflare doesn't list that condition as supported on R2, so expect it there.

To delete entries and blobs on such an endpoint, set `allow_unconditional_delete = true` next to the other keys of the driver, or use `with_allow_unconditional_delete(true)` in code. It is off by default because of what it costs: the object is looked at again and then deleted with a plain request, and **a write that lands between those two requests is lost**. Whoever made it was told it succeeded, nothing reports the loss, and `Collection::restore` can't bring that value back. Set it only if nobody writes to a name while it is being deleted or expires, or if you can afford to lose that write. It also lets `gc::sweep` finish deletes that failed before it was set. Rebalancing a `ShardedIndex` and direct calls to `Backend::delete_cas` still fail, and where the endpoint does honour the condition nothing changes.

AWS S3 general purpose buckets honour the condition, and so did RustFS 1.1.0 when tried. MinIO
(RELEASE.2025-10-15) ignores it. Besides the calls above, this is what to expect without it, and without the setting:

- A refused `Collection::delete` leaves the entry as it was, readable and listed, and also a tombstone marked
  `PurgeState::Pending`: the delete is still owed, and `list_tombstones` shows the name. `gc::sweep` tries it again,
  and its report is not complete. `reencrypt` skips the entry as `PendingDelete`, so `forget_key` refuses. To settle
  it, do one of these: `restore` the name, which keeps the entry; write a new value to it, which the next sweep leaves
  alone; or set `allow_unconditional_delete` and run `gc::sweep`, which deletes the entry.
- A `ShardedIndex` that was already in the middle of a rebalance stays there: v0.7.1 and older could start one on
  such a store. Its entries stay reachable, but `begin_rebalance` says that one is in progress and
  `complete_rebalance` fails, with `allow_unconditional_delete` too.
- Where `gc::sweep` had to date an archived version itself, having found no record of when it was archived, pruning
  that version leaves the small record behind, with a warning in the log.

### Keys on MinIO and RustFS

Both take fewer keys than S3: at most 255 bytes between two slashes. s3db allows longer names, so a write under such
a key fails with `ErrorKind::Refused`: in a `Collection`, for instance, when the last part of the name is over 250
bytes, since `.json` follows it. The same goes for an index value that ends its key, over 250 bytes under
`Segment::Raw` or 187 under `Segment::Base64`. The spool doesn't queue a write the server has refused; one queued while
the server couldn't be reached is later set aside in `rejected` (see `spool` below). RustFS also turns down empty, `.`
and `..` parts and some control characters.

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
- **`forget_key` always refuses**, since nothing can tell whether there is a hidden entry from before. `reencrypt`,
  backups and migrations log a warning. To drop a key: run `scan_key_usage`, look for hidden entries as below, and call
  `forget_key_unchecked`.

`s3` and `r2` find out once per backend, the first time such a name is created, or one of those calls is made: they
write two small objects under `.conf/s3-delete-probe/`, list them and remove them, five requests in all. If that fails,
so does the creation or `forget_key`. AWS S3 and RustFS list both keys, and nothing changes there.

Only MinIO's disks tell which entries are hidden. This prints their keys; give it the directory of the bucket on every
drive:

```sh
find /mnt/drive*/my-bucket -name xl.meta -printf '%P\n' | sed 's|/xl.meta$||' | sort -u |
  awk '{ seen[$0] } END { for (key in seen) { above = key
    while (sub("/[^/]*$", "", above)) if (above in seen) { print key; break } } }'
```

Read each one with the name it has, write it under another, and delete it, all before a key is forgotten.

**Not covered**: keys you write yourself with `Backend::put_cas`, `put_json` or a `WriteCoalescer`, prefixes under
`.json/` for an index or a `Table`, and a key given to `TxnOp::create` or `UpdateOp::create` for a collection whose
suffix isn't `.json`. Nor is an entry `par` refused where a `par.json/kid` from an earlier version is, which it hides.
Don't put a key below `<another key>/`.

Each engine refuses a directory holding the other's data, so switching needs `s3db-local-migrate`. Stop every writer before running it, or writes made meanwhile can be left behind. With `engine = "redb"` several processes, and several backends in one process, can have the directory open and write to it; write transactions take turns. A process running v0.6.3 or older has it to itself: whichever comes second, it or this version, gets an error. That also holds between processes of this version where the filesystem has no byte-range locks or the directory isn't writable. Reads through a cache can miss another process's writes for its TTL.

`engine = "redb"` doesn't refuse a directory holding unrelated files: it creates its database next to them and never shows them. That is also what it takes data of the `files` engine for if all that tells it apart is missing, as in a directory copied without the version counters (`<key>.s3dbrev`), the lock files (`<key>.s3dblock`) and `.conf/encryption.json`: it opens as an empty bucket, with the files left as they were.

With `engine = "files"` the version of each object is a number in a file next to it, `<key>.s3dbrev`. An object whose number is damaged can't be read or replaced: the error is an `ErrorKind::Corrupt`. The passes over many objects report it and go on with the rest, and none takes it for done: `reencrypt` and `scan_key_usage` have it in `unreadable`, so `forget_key` refuses; `compat::check` has it in `UnreadableRecords` if it is one of this crate's records, and `compat::apply` in `ApplyReport::unmigrated`; `gc::sweep` and `MaintenanceScanner::run` prune nothing of that entry and have it in `GcReport::unreadable`, `reindex` in `ReindexReport::unreadable`, and `Blob::sweep_all_orphan_parts` leaves the parts of that blob and has it in `SweepReport::unreadable`. Those four calls return `Ok` then: check `is_complete()` of what they return. A migration stops there and is resumed by running it again, and a backup isn't made without it. To repair it, call `LocalBackend::repair_counters`, or run `s3db-inspect --local <dir> repair-counters --apply`. It gives a version that no etag from before has to each object whose number is damaged or missing, repairs the bucket's own record (`.s3db-etag-floor.s3dbrev`) and reports what it did. It changes no object, others can go on using the bucket, and it never runs by itself. `check_counters`, or the command without `--apply`, only looks. The one thing it can't rule out is a version given while the clock was ahead, if the clock was set back since and nothing in the bucket shows that version. A delete of that object that wasn't confirmed has to be made again. If the object doesn't matter, `Backend::delete` removes it.

What the crate keeps about an entry doesn't stop it from being replaced or deleted when its number is damaged. Without the creation time, the version archived doesn't have it. If that very value was archived already, by a write that didn't land, that copy stays as it is: `get_version` and `restore` fail with `ErrorKind::Corrupt` until `repair_counters` is run. A copy that holds another value, or can't be opened, does stop it, and nothing is lost.

A number above 2^62, which no clock gives, is damage too, with either engine. Its object can be read, replaced and deleted, and the next write gives it a number of the clock's again. `repair_counters` does so without a write.

An object without that file, as in a directory copied without them, is read, replaced and deleted like any other. Its etag is `unnumbered-` and a hash of its content until the next write gives it a number again. Only a delete of it that wasn't confirmed before the number was lost is left undone, since nothing tells whether it was for this version, not even once `repair_counters`, a number written by hand or `s3db-local-migrate` has taken the place of the lost one: `gc::sweep` counts it in `tombstones_in_doubt`, and `reencrypt` skips the entry as `PendingDelete`. Delete it again if it is to go; `GcReport::tombstones_in_doubt` says what to do if it is to stay.

The tuning types (`ResilienceConfig`, `CacheConfig`, `GcConfig`, `ExpiryConfig`, `LsmMaintenanceConfig`,
`MemoryBudget`, `EncryptionMode`) are all `Deserialize`, so one file can carry them: flatten `BackendConfig` into your
own struct and pass each section where it belongs. Durations are in milliseconds and their keys end in `_ms`. A key
none of these types knows is an error, not a default, and that includes any key next to the flattened backend that your
struct doesn't name.

```rust
#[derive(serde::Deserialize)]
struct AppConfig {
    #[serde(flatten)]
    backend: s3db::BackendConfig,
    #[serde(default)]
    resilience: s3db::ResilienceConfig,
    encryption: s3db::EncryptionMode, // use `bootstrap::get_or_create_cipher_for`
}
```

```toml
driver = "s3"
bucket = "novels"
region = "eu-west-1"
access_key_id = "..."
secret_access_key = "..."

[encryption]
mode = "enabled"

[resilience]
local_dir = "./local"   # the write-intent journal
max_concurrent_get = 128
```

**A serialized config is secret material** — these types derive `Serialize`, so writing one out puts every credential in the clear. Set file permissions accordingly.

## Encryption

On by default: XChaCha20-Poly1305 (or AES-256-GCM) with an Argon2id-derived key, one salt per bucket.
`EncryptionMode::Disabled` is an explicit opt-out and gives up tamper detection along with confidentiality. The
`bootstrap` and `cipher` module docs describe the framing, and how the algorithm can change without re-sealing
everything.

A bucket written with encryption disabled isn't converted by turning it on: copy it into a new bucket, as the `bootstrap` module docs describe.

### What encryption does not protect

Values are encrypted and authenticated. The storage provider, or anyone who can access the bucket, still:

- **sees** object names, indexed values, sizes, timestamps and expiry deadlines
  ([details below](#what-can-be-read-without-the-key));
- can **delete** objects, hide them from listings, or put back an **older version** of one, without being detected;
- can **empty the bucket**, which `get_or_create_cipher` then initializes again as a new one, with no error. After
  the first run, open with `open_cipher` or `open_pinned_cipher` (below), which never create one.

Changing the passphrase does not revoke a leaked one: an old copy of `.conf/encryption.json` still unwraps the
same data key. Use one passphrase per bucket.

**Use a different passphrase for every bucket, and pin each bucket.** Encryption proves that a passphrase holder wrote the data, not that you are looking at the right bucket: whoever hosts two buckets under one passphrase can serve either as the other, encryption config included, and without a pin nothing detects it.

```rust
use s3db::bootstrap::{bucket_fingerprint, get_or_create_cipher, open_pinned_cipher};

let pin = match stored_pin {
    Some(pin) => pin,
    None => {
        // First run only.
        get_or_create_cipher(backend, passphrase).await?;
        let pin = bucket_fingerprint(backend, passphrase).await?;
        save_pin(&pin)?; // anywhere whoever hosts the bucket can't change it
        pin
    }
};
let cipher = open_pinned_cipher(backend, CipherAlgorithm::default(), passphrase, &pin).await?;
```

The fingerprint isn't secret and survives `change_passphrase`. With `key_rotation`, use `KeyRing::fingerprint` and `open_pinned_keyring`, and store the fingerprint again after every `rotate`. A pin doesn't detect older versions of individual objects being served.

### What can be read without the key

Object keys are stored as they are, so listing the bucket shows:

| Keys | What they show |
|---|---|
| `<prefix>/<name>.json` | collection prefix and entry name; blobs alike |
| `<prefix>/.history/<name>/…`, `.created/` | which entries have archived versions or were created |
| `<prefix>/.created/.by-hash/<hash>.json`, `.expiry-at/.by-hash/…` | the same as without the hash, but not the name: only for names with no room for `.json` after them, or on the `files` engine for one of two such as `a` and `a.json/b`, and a plain SHA-256 as below |
| `<prefix>/.deleted/.by-hash/<hash>/<time>-<random>.json` | how many entries were deleted and when. The hash is a plain SHA-256 of the name: anyone who guesses the name can confirm it |
| `<prefix>/.rewrites/<time>.json`, `.rewrites/pruned.json` | when a migration ran and roughly how many entries it rewrote |
| `<prefix>/.expiry-at/<name>.json` | which entries expire, or did |
| `<prefix>/.expiry/<deadline>/.by-hash/<hash>-<id>.json` | when they do. The hash is a plain SHA-256 of the name |
| `<root>/<kind>/<value>.json` | each value in a `SecondaryIndex` or `ShardedIndex` (the latter under a shard directory) |
| `<root>/<kind>/<value>/<member>.json` | every value of a `MultiIndex` with all its members: who is in which group |
| `<root>/<kind>/.h1/<hash>.json`, `.h1/<hash>/<member>.json` | with `Segment::Hashed`: how many values an index has, which members share one and how many, but not the values |
| `<prefix>/.parts/<name>/<time>-<random>/<part>` | when a blob was written and how many parts it has |
| `<table>/sst/<time>-<random>.sst` | LSM table names and when each SSTable was written |
| `.conf/reencrypted/<time>.json`, `.conf/reencrypted/pruned.json` | when `reencrypt` ran and roughly how many entries it rewrote |
| `.conf/backups/<id>/…` | backup ids and, again, the prefixes and names they hold. A name with no room for `.json` after it, or on the `files` engine one of two such as `a` and `a.json/b`, is only there as its plain SHA-256, blobs included, except in `.history/` |
| `.conf/txn-update/.locks/<key>.json` | which keys a transaction holds, including one a crash left locked |

`Segment::Raw` is the value itself and `Segment::Base64` is reversible encoding, not a hash: neither hides the value,
so an index on e-mail addresses lists every address. `#[derive(Entity)]` uses `Raw` unless told otherwise.

`Segment::Hashed` names each entry by a keyed hash of its value (HMAC-SHA256, 43 characters whatever the value's
length) under a secret of the bucket, the `IndexHasher`, kept sealed at `.conf/index-hash.json`:

```rust
let hasher = IndexHasher::get_or_create(&backend, &cipher).await?; // setting the bucket up
let hasher = IndexHasher::open(&backend, &cipher).await?;          // every later start: never creates one
let by_email = SecondaryIndex::new("users.index", "email", Segment::Hashed(hasher.clone()));
```

With `#[entity(index(segment = "hashed"))]` the generated methods take the hasher after the cipher
(`user.claim_email(&backend, &cipher, &hasher)`), and `User::email_index(&hasher)` takes the place of `EMAIL_INDEX`.
What it does not hide:

- that two entries of one index have the same value, how many values there are and how many members each has: enough
  to recognise the values of a field that has few of them, such as a state or a role;
- member names and entry names, and when each entry was written, which ties a hash to the entry written with it;
- the hash of a value to whoever can make the application index one of their choice and watch the bucket;
- roughly how long a value is: the entry holds it, padded to a multiple of 256 bytes, so the size shows how many of
  those blocks it takes;
- anything to whoever holds the data key, since the secret and the values are sealed under it. After a data key leaked,
  rotate it and then replace the secret, as below.

A hashed index has no `resolve_range`. A passphrase change doesn't touch the secret, and after a key rotation
`reencrypt` writes it again under the new key. A backup doesn't include it, as it doesn't include indexes. Without it
no hashed entry can be found, so keep a copy of that object, and a new one after each rehash or key
rotation. If it goes missing, both `IndexHasher::open` and `get_or_create` fail rather than use another one over the
entries there are: put the copy back.
With no copy every hashed index is lost: stop the writers, delete everything under the `.h1/` and `.h1-<n>/` directories
of every index, call `get_or_create`, and make the indexes again with `reindex`.

An index that already has entries moves in two steps, with its writers stopped: `copy_to_hashed`, on the hashed
`SecondaryIndex` or `MultiIndex`, copies every entry to its hashed name, and once the application reads the hashed
index, `clear_unhashed` deletes the old ones that have their copy. Both can be run again after an interruption.

```rust
let by_email = SecondaryIndex::new("users.index", "email", Segment::Hashed(hasher));
// The segment the entries have now, and a value one of them is known to have.
let report = by_email.copy_to_hashed(&backend, &cipher, Segment::Raw, "ana@example.org").await?;
// Later, with the same two:
let report = by_email.clear_unhashed(&backend, &cipher, Segment::Raw, "ana@example.org").await?;
```

Nothing stored says how the names were made, and with the wrong segment every value would be hashed wrong and every
lookup would miss. So the copy is refused, with nothing written, unless the entry of the known value is found under the
name that segment gives it. Take the value from the application's data, not from a listing, which shows names and not
values. The entries of `claim_once_typed` are base64 whatever the segment: pass `Segment::Base64` and the typed value.
The copy also refuses `Segment::Raw` when every name is one `Segment::Base64` could have given; an index whose values
really look like that is made again with `reindex`. One under `Segment::Raw` that mixes typed keys and text takes two
copies, since a name doesn't say which it is and neither copy can tell: from `Segment::Raw` with a text as the known
value, and from `Segment::Base64` with a typed key. The second reports as `skipped` the texts that aren't base64.

The copy leaves the old entries as they were. Before `clear_unhashed`, which can't be undone, check that:

1. the report `is_complete()` and `checked` is about the number of entries the index should have;
2. the hashed index resolves several values taken from the application's data (`resolve`, `resolve_typed`, or `members`
   for a `MultiIndex`), of each kind it holds, and gives for each what the old index does.

If a lookup misses, don't clear: the old index is intact, and what the copy made is all under `<root>/<kind>/.h1/`
(`.h1-<n>/` after a rehash). Make the hashed index with `reindex` instead, once that directory is emptied.

`clear_unhashed` deletes nothing unless the hashed index has the known value, and then only the entries whose value it
has with the same stored for it. The others are left and listed in the report: `missing` (never copied, or released
since), `conflicts` (it has the value with something else) and `skipped` (not entries of this index, or they don't open,
or their name doesn't say which value it is). Don't run the copy again for a value released since, which would bring it
back. Once you know that none is needed, pass the lists to `Backend::delete_many`.

Under `Segment::Raw`, a name that is also valid base64, as every UUID and most hexadecimal digests are, can be a text
or a typed key. In a `SecondaryIndex` it is deleted only if the hashed index has both, as after the two copies above,
and is `skipped` otherwise. If nothing was ever claimed in the index with `claim_once_typed`, say so by calling
`clear_unhashed_untyped` instead, which deletes those too once the hashed index has them.

An old entry that a writer changes while it is being cleared is compared again and not lost. On a store without
conditional deletes (R2, MinIO) that leaves a gap of one request between the last look and the delete, so there make
sure that every writer has left the old layout.

After a rehash, each old entry is compared with the new one by the value it holds; `from` doesn't matter for them. Those
without their value (see below) are deleted when the new index has at least as many entries that hold the same, and
otherwise all of those are listed in `missing`. Equal counts don't prove that the values are the same ones, so resolve
several first. Clear before the writers are back if you can: what they release or change is reported from then on.
`clear_unhashed` refuses to start while a rehash is under way, and leaves alone the entries of one that begins, or even
ends, while it runs.

A hashed entry holds its value inside the sealed object, which `index_hash::HashedEntry::parse` tells apart from what
was stored for it. Entries of a 0.8.0 build from before that don't have it, nor do those written with `put_json` or
`TxnOp::create` at the index's `key`: use `claim_op`, `add_op` or `put_op` of the index in a transaction instead. They
resolve like any other. `reindex`, `copy_to_hashed` or writing them again through the index gives them their value, and
`compat::check` with `sealed_formats` reports them as `Issue::HashedWithoutValue`.

A new secret moves the entries by itself, those that no collection can give back included. With the writers stopped:

```rust
let next = IndexHasher::begin_rehash(&backend, &cipher).await?;
// The same for every hashed index: nothing in the bucket says which there are.
let by_email = SecondaryIndex::new("users.index", "email", Segment::Hashed(next.clone()));
let report = by_email.rehash(&backend, &cipher).await?;
// Once every index was moved and each report `is_complete()`:
let hasher = IndexHasher::complete_rehash(&backend, &cipher, &next).await?;
// The entries of the old secret:
let report = by_email.clear_unhashed(&backend, &cipher, Segment::Raw, "ana@example.org").await?;
```

Until `complete_rehash` the old entries go on answering and nothing has changed for readers, so an interrupted rehash is
simply run again. `complete_rehash` and `abandon_rehash` take the hasher so as never to end a rehash that somebody else
began. What can't be moved is listed and stays where it is: `without_value` has to be claimed again, with `reindex` or
your own claims, in the index of the new secret before completing. The `index_hash::rehash` module docs have all the steps.

To move from the names in the clear, a `ShardedIndex` is made again with `reindex` instead, then `clear_unhashed`. The
old names stay in the provider's logs and in the old versions of a versioned bucket.

Sizes are close to exact, but for hashed index entries. Entries, index values and blob parts are not compressed: a
sealed object is the length of its MessagePack form plus 41 bytes. LSM blocks may be compressed, and an SSTable shows
how many blocks it has and how long each is; row keys and values are sealed. Each sealed object also says in the clear
which algorithm sealed it and whether it was compressed. `.conf/encryption.json` is not encrypted: salts, wrapped keys
and, for a keyring, key ids and when each was retired. The provider also sees every request, so it knows which objects
are read and written, and when.

Put nothing secret in a name, a prefix, a member, or an index value that isn't hashed.

### Passphrases

A passphrase is used as the UTF-8 bytes given: nothing is trimmed and **no Unicode normalisation** is applied. Text with
non-ASCII characters can be written in more than one way that looks the same (`é` as one code point, or as `e` and a
combining accent), and those derive different keys, so a passphrase typed on another system may not open the bucket.
Normalise it, to NFC or NFKC, before every call that takes one, always the same way. For a bucket already created, the
bytes used then are the passphrase. To move to the normalised form, call `bootstrap::change_passphrase` with the old
bytes as the current passphrase. With a keyring, `rotate` to the normalised one; the old bytes stay needed, as the
retired key's passphrase, until `reencrypt` and `forget_key` have removed that key.

### AES-256-GCM nonce limit

This only concerns AES-256-GCM. Its 96-bit nonce is random, so one key must not seal more than **2^32** (4,294,967,296)
times; the default XChaCha20-Poly1305 has a 192-bit nonce and no limit is applied to it. A `Cipher` refuses to seal past
2^32, but the count lives in memory: its clones share it, while every process, every restart and every `Cipher` built
anew (another `get_or_create_cipher` or `KeyRing`) starts at zero. N writers can therefore seal N times as much under
the same data key without any of them noticing. Every seal counts, among them each write attempt, the two that archiving a replaced value takes, each 4 MiB chunk of a
stream and each LSM log record.

To bound the total, persist `Cipher::nonces_issued` and restore it with `Cipher::seed_nonces_issued` before sealing
anything, adding up all writers. Otherwise, if you can't estimate that the total stays far below the limit, use the
default algorithm. `change_passphrase` keeps the data key, so it does not reset the total; a new data key does.

## Errors name your keys

The text of an error, and the keys and errors in reports such as `UnreadableObject`, quote entry names and object
keys. Under `Segment::Raw` and `Segment::Base64` an index key holds the indexed value itself (Base64 is reversible),
and a rejected name or value may be quoted as it was given. This is on purpose, so that a failure says what it is
about. If names or indexed values are personal or secret, don't log these errors as they are, nor send them to whoever
made a request. The library's own log lines leave names and keys out above debug level; at debug level, the
`s3db::detail` target has the whole error.

## Resilience stack (opt-in)

```rust
let backend = s3db::resilience::build_resilient_backend(raw_backend, config, metrics).backend;
```

`MeteredBackend -> SpooledBackend -> CachedBackend -> RetryBackend -> ThrottledBackend -> driver`. Spooling (durable local write-intent) is unconditional for any driver that isn't already `local` — see `resilience`/`spool`'s module docs for the composition order and why. `cache::TypedCache<T>` is the opt-in alternative that caches decrypted values instead of raw bytes.

**Reads can be stale across processes.** The stack always caches raw bytes, and nothing tells it about writes made elsewhere, so a `get` can return a replaced or deleted version for up to `resilience.cache.ttl` (30 s by default). A CAS write on a stale etag still comes back `Cas::Conflict`, but do not act on a `get` alone, as in a permission check or a check before an unconditional `delete`: use a backend without this cache, or set `ttl_ms = 0`.

**An `Err` from a conditional write may still have been applied.** The S3/R2 driver gives `put_cas` and `delete_cas` a single attempt. `RetryBackend` (part of the stack above) retries and re-reads to recognise its own write; with the bare driver from `build_backend`, as in the quickstart, re-read before retrying.

**Upgrading from 0.6.3 or older with a `disk` cache:** those versions wrote their files straight into the cache `dir`. They are no longer removed, so delete them by hand once; the `s3db-cache-*` subdirectories are the current cache's.

## Storage primitives

- **`Collection`** — one object per entity, CAS'd, with `update` (CAS retry loop; `update_existing` never creates the entry), history, soft-`delete`/`restore` (tombstones, one per delete; `restore` undoes the last). `put`, `update` and `put_with_index` archive the value they replace, readable with `list_versions`/`get_version`. That takes two more reads and two more writes per overwrite, and one more write per creation, and archived values pile up until `GcConfig::history_max_age`, unset by default, prunes them. `Collection::new("…").without_history()` turns it off for that collection: use it for counters and other values rewritten all the time. A deleted value stays archived too, for `restore`, also `without_history()`: after deleting a secret call `forget_deleted_history`. While the store can't be reached an overwrite fails before it is sent, so the spool holds nothing of it; creations are still spooled.
- **`Singleton`** — same shape, one fixed key, no history.
- **`Blob`** — a value spanning several objects past the 256 KiB single-object cap, still addressed and CAS'd as one thing. A write that dies halfway leaves parts that nothing names: `sweep_all_orphan_parts` removes those of every blob under the prefix, and nothing runs it for you. A blob whose manifest can't be read keeps its parts and is no error: check `is_complete()` of the `SweepReport`, and its `unreadable`.
- **`SecondaryIndex`** / **`MultiIndex`** — unique and non-unique lookup pointers. A unique claim and the entry it points to are two objects: `claim_self_healing`, write the entry, then `confirm_claim`, which says if somebody else took it over in between; `release_if_unused` frees one its holder has no use for. `MultiIndex` opens every entry it counts as a member; its `*_unverified` calls go by key names alone, which anyone who can write to the bucket can create, so never decide on access with them. `reindex`, on these two and on `ShardedIndex`, makes an index again from the entries of its collection.
- **`ShardedIndex`** — `SecondaryIndex` that spreads across shards for a hot index, with online, two-phase rebalancing. That needs a store with conditional deletes; elsewhere it stays with the shards it has. Behind a `CachedBackend`, `resolve` can see another process's changes up to one cache TTL late; claims and releases read past the cache.
- **`#[derive(Entity)]`** (from `s3db-macros`) — implements the `s3db::Entity` trait (`get`, `put`, `delete`, `list_keys`, …) and generates the claim, resolve, release and reindex methods of each index as a second trait, `UserIndexes` for `User`. `#[entity(collection = "…", without_history)]` turns its history off. Its `put` and `delete` don't claim or release indexes: call `claim_<field>`/`release_<field>` yourself. `release_<field>` leaves a value another entity holds alone and returns `false`. `reindex_<field>` claims the field for every stored entity.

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

```rust
use crate::model::{User, UserIndexes}; // UserIndexes: only outside the struct's module
use s3db::Entity;                      // the trait and the macro

let created = user.put(&backend, &cipher, None).await?; // Cas::Conflict: the name is taken
user.claim_email(&backend, &cipher).await?;
let found = User::find_by_email(&backend, &cipher, "ana@example.com").await?;
```

A method of the struct's own with the same name wins; `Entity::put(&user, …)` is then the trait's.

Object keys sort as bytes — `ordinal::encode_u64`/`encode_i64` give fixed-width names so numeric order matches lexicographic order.

## Transactions

- `txn::run` — several create-only writes as one all-or-nothing unit; `txn::recover_stale` sweeps a crash mid-transaction.
- `txn_update::run_update` — the same for a mix of creates and updates, on drivers without a native transaction (`redb`'s `AtomicBackend` skips this entirely). `recover_stale_updates` finishes what a crash left; a committed value that can never be written to its key is kept under `.conf/txn-update-aborted/`, to be resolved by hand (see the module doc).
- On an endpoint without conditional deletes (R2, MinIO), undoing a `txn::run` reads each key again and then deletes it. Whatever is written to the key between those two requests, for instance by a retry of the same batch, is deleted instead.

Neither keeps history: the values a transaction replaces are gone, and it doesn't record when it creates an entry.

## Maintenance (all opt-in)

- `migrate` — versioned schema rewrites per collection, resumable from a stored cursor. Stop writers while one runs. `baseline` refuses while a migration is unfinished; `abandon_migration` gives one up, leaving the collection half rewritten. Archived versions keep the old shape unless `migrate_history` rewrites them too, which destroys the originals.
- `gc::sweep` / `MaintenanceScanner` — tombstone purge, history pruning, expiry, run together across every registered collection. What they couldn't read or finish is no error: check `is_complete()` of each `GcReport` or `MaintenanceReport`, and `GcReport::unreadable`.
- `ttl` — deadline-in-the-key expiry, identical on every driver. `set_ttl` takes a `Duration` and `set_expiry` a `SystemTime`; nothing expires until `expire_due` or `MaintenanceScanner` runs. Expired entries can be restored like deleted ones, and take space until `GcConfig::history_max_age` prunes them, unless `ExpiryConfig { soft: false }` deletes them for good. Entries that couldn't be expired are not an error: check `ExpiryReport::failures`. On an endpoint without conditional deletes (R2, MinIO), a name whose deadline was cancelled or carried out keeps a small object under `.expiry-at/`, until it is given a deadline again. On any endpoint, a name keeps one from then on if a process died while setting or cancelling its deadline and a sweep had to clean up after it.
- `backup::backup_collection`/`restore_collection` — logical backup/restore, fuzzy-snapshot consistency. `backup_blobs`/`restore_blobs` do the same for a `Blob`. A restore refuses a destination that already holds entries unless `RestoreOptions` say `OnExisting::Overwrite`; keep writers out until it returns. An interrupted `restore_collection` goes on where it was when run again; if its backup is damaged by then, `abandon_restore` gives it up, leaving the collection half restored, so that another backup can be restored over it. `delete_backup` deletes everything under one backup id. Archived versions, creation times and expiry deadlines are included, and a version whose archive time is damaged in the backup comes back without it, though `backup_collection` refuses to copy a damaged one: delete the object its error names; indexes, LSM tables and the encryption config are not: keep `.conf/encryption.json` safe separately. After restoring into another bucket, run `reindex` on each index, until its report `is_complete()`, before letting writers in: until then lookups by an indexed value find nothing, and a unique value can be claimed by somebody else.
- `snapshot::ReadSnapshot` — best-effort, time-bounded point-in-time reads over a collection's history. Transactions and collections `without_history` keep none: after one of their writes a snapshot returns the newer value. Reading through a snapshot past its `max_duration` is an error; `close` ends it earlier.
- `key_rotation` — rotate the data key and its passphrase without losing access to what's already encrypted: pass `KeyRing::cipher()` to everything, and take a new one after `rotate`. `reencrypt` then moves the whole bucket to the new key and `forget_key` drops the old one, refusing while any object may still need it. Flush LSM tables (and read with `Table::read_log` any log that no longer opens) and drain spools first; their local files aren't covered, except in the spool of the backend you pass (the one `build_resilient_backend` returned): both look at the writes it set aside, their reports count the ones still queued, and `forget_key` refuses while there are any. It also refuses while a file of that spool can't be looked into, because another process has it open or it changed less than a minute ago (`unseen_files` in the reports): stop the processes that share the directory first. `forget_key_unchecked` looks at none of this, and what still needs the key is lost. A `rotate`, `forget_key` or `change_passphrase` that returns an error is never applied later by the spool, but it may have been stored if only the answer was lost: keep both passphrases until the bucket has opened with one of them. Run `reencrypt` once from every machine that has a spool. If you wrap the stack in a `Backend` of your own, forward `Backend::as_spool` in it, or that spool goes unnoticed. It is chosen when the bucket is created: a keyring bucket is not interchangeable with a `bootstrap` one, and `bootstrap::change_passphrase` does not work on it.
- `spool` — local write-intent journal, already wired in by `build_resilient_backend` for non-local drivers; replaying what a crash left is your call (`SpooledBackend::recover_pending`); its report counts what it delivered, what is still pending, the spool files it could not look into yet and the writes it set aside, in the spool's `rejected` directory, because the server can never hold their key or because they were to create one that already had another value. A queued creation that had landed is not brought back after a `Collection::delete` as long as history still holds its value, so let `GcConfig::history_max_age` outlast the time writes may stay queued. Known limit until 0.9.0: in other cases it can bring back a key deleted from another machine or through another spool directory. Not every write is queued: a migration, a backup or restore, a rebalance, a delete, a deadline, a `Blob::put` or an LSM lease or flush that returns an error is not applied later, so call it again. The files set aside stay sealed under the data key; `key_rotation::reencrypt` moves them to a new one. Nothing delivers or deletes them: the `spool` module docs say what is in each file and what to do with it.

Deleted entries stay restorable until garbage collection purges them, and archived versions, of every value replaced
since the entry was created, can outlive them, also after `delete_without_archive` or a hard expiry:
do not treat `delete` as erasure.

## LSM tables (opt-in)

`lsm::Table` — WAL + memtable + SSTables + compaction, for rows instead of one-object-per-entity. A table has one writer, and rows not yet flushed exist only on its local disk. `Table::open(config, access)` asks how a second one is kept out, because two writers silently corrupt the table. `WriterAccess::Leased` takes a `WriterLease`, which refuses it across machines; renew it on your own timer with `Table::renew_lease`. It is not a fence, since a holder whose lease expired can still write until it notices. `WriterAccess::SingleProcess` is for a table that no other process writes, and needs no renewal. Opening with it fails while the table has a live lease, or one that can't be read. It doesn't keep a later writer out, but that one replaces it: the next flush of the earlier handle fails without publishing, it takes no more writes, and rows it had not flushed stay in a log that no longer opens. Every other process reads through `Table::open_read_only`. Drive `lsm::maintenance::tick` from your own timer.

Flush before handing a table over to another machine. A log left with unflushed rows is refused at `Table::open` once another writer has opened the table, because replaying it would put those rows over newer ones; move the file away to open the table without them.

`Table::read_log(&config)` returns those rows without changing the log, once no handle has it open. Nothing says whether they are newer than the table's, so compare before writing them again:

```rust
let log = Table::read_log(&old_config).await?;
if log.missing_records > 0 {
    // The file lost that many acknowledged writes at its end: these rows may be out of date.
}
// `log.unreadable_bytes` alone is a write that a crash interrupted, which nobody was told had landed.
let mut conflicts = Vec::new();
for (key, value) in log.rows {
    match (table.get(&key).await?, value) {
        (None, MemValue::Put(bytes)) => table.put(key, bytes).await?,
        (None, _) => {} // deleted, and the table doesn't have it
        // An older value that this one replaces, or one written since: yours to decide.
        (Some(current), value) => conflicts.push((key, current, value)),
    }
}
table.flush().await?;
```

A key the table doesn't have may also have been deleted since. The library never removes a refused log: delete `wal_path` and `<wal_path>.rotating`, if there is one, when you no longer need them. Read it before `forget_key` drops the key it was written under. A log damaged before its end is an `ErrorKind::Corrupt` and returns nothing. `Table::salvage_log(&config)` is for that one: it returns the rows around the damage, and in `gaps` every place where something is missing, with how many acknowledged writes were there if the log says. Any of its rows may be older than one lost in a gap, so none should go back into the table unchecked. A log that has only lost acknowledged records at its end can also be opened as it is, with `TableConfig::accept_lost_records` (`accepting_lost_records()`, off by default): for a disk that confirms writes it doesn't keep.

The log counts its records, so `Table::open` refuses one that lost acknowledged writes, wherever it was cut. Not noticed: the loss of only the last write when the power also went right after it, a log emptied, deleted or cut within its first bytes, and an older copy of the whole file. A log begun by v0.7.x or older has no count until the next flush.

The WAL takes one writable handle at a time: a second `Table::open` on the same `wal_path`, in this process or another, fails until the first is dropped. The lock is an advisory one on a `<wal_path>.lock` file, which is left in place on purpose; do not delete it while the table is open. On a filesystem without file locks the table opens anyway, with a warning and without this check.

## Upgrading from older releases

Every release reads what the ones before it wrote, back to v0.1.0, so an upgrade needs no migration to keep
working. The module `s3db::compat` is for what an upgrade leaves to do: work an older release left halfway,
formats that are still read but weaker than the current ones, and leftovers nothing reads any more.

1. Stop the processes of the older release, sweeps included. They can't read what this one writes with
   AES-256-GCM, they don't see the lock this one takes on a key over 187 bytes nor the tombstones it stores (their
   `restore` finds nothing to restore), and their `gc::sweep` takes the
   times and records this one keeps for something else (it can prune an archived version at once, or record a
   pending delete as done).
2. A bucket created by v0.3.0 or older: keep a copy of `.conf/encryption.json` and run
   `s3db-inspect migrate-bootstrap --apply`. Nothing else is rewritten.
3. `compat::check(&backend, Some(&cipher), &CheckOptions::default())`, or `s3db-inspect compat check`. It writes
   nothing, and says which releases wrote each kind of record and object in the bucket (also when several did)
   and what each asks for:

   | Severity | Meaning |
   |---|---|
   | `Blocker` | `apply` rewrites nothing while it is there: an unfinished transaction, migration or restore, records of a later release |
   | `Action` | Only you can do it; the finding's `advice` says what |
   | `Optional` | A step of `apply` does it, and nothing breaks without it |
   | `Info` | The ordinary calls of this release deal with it |

   Collections under `.conf/` are checked and upgraded like any other, except under the prefixes this crate keeps
   its own records at (`.conf/backups/`, `.conf/txn/`, `.conf/txn-aborted/`, `.conf/txn-update/`,
   `.conf/txn-update-aborted/`, `.conf/wal/`, `.conf/snapshots/`, `.conf/snapshots-unreadable/`,
   `.conf/reencrypted/`, `.conf/s3-delete-probe/`): what is there can't be told from its own and is left as it is.

   If v0.6.3 or older may have been migrating a collection when it died, give that collection in
   `CheckOptions::collections` (`--collections` in the shell): see below.
4. `compat::apply(&backend, &cipher, &options)`, or `s3db-inspect compat apply`, runs the steps you choose:

   | Step | Does | Reuses |
   |---|---|---|
   | `RecoverTransactions` | Rolls back the `txn::run` batches that never finished | `txn::recover_stale` |
   | `RecoverUpdates` | Finishes or rolls back each `run_update`, also under the lock names of v0.7.x | `recover_stale_updates` |
   | `SettleDeletes` | Finishes the deletes that weren't confirmed, on the collections you give | `gc::sweep` |
   | `MoveTombstones` | Gives a key of its own to each tombstone at the one all the deletes of a name shared up to v0.7.1. Optional: they are read, swept and restored from where they are | |
   | `MoveTimes` | Not an upgrade, and only when asked: for a bucket of the `files` engine copied to another store, see [Copying a bucket of the `files` engine to another store](#copying-a-bucket-of-the-files-engine-to-another-store) | |
   | `ResealOlderFormats` | Seals again what v0.7.1 and older wrote with AES-256-GCM, and the streams of v0.6.3 and older. Also the writes set aside by the spool of the backend you pass (in the shell, the one in `--spool <dir>`). Those still queued there, and the spool files that can't be looked into, are only reported: `SpooledBackend::recover_pending` delivers them | the sweep of `key_rotation::reencrypt` |
   | `RemoveWalRecords` | Deletes `.conf/wal/`. Needs `allow_delete` | |
   | `HashIndexes` | Not an upgrade, and only when asked: copies the indexes you give to names made with a keyed hash. Deletes nothing | `copy_to_hashed` |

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
   Nor does it queue there what `apply` fails to write: run it again.
5. Config files: `compat::config::upgrade_tree` renames the duration keys v0.8.0 named after their unit, on the
   parsed tree of any format. `s3db-inspect compat config file.json` prints a JSON file converted.

### Copying a bucket of the `files` engine to another store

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
copy tells it from one that `expire_due` found missing. Names with a last part over 100 bytes need none of this: every store looks for them at both keys.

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

## Everything else

`Collection::get_many` (bounded concurrent reads, with a result per name), `BatchLoader` (the same by key), `HealthProbe` (real round-trip readiness), `WriteCoalescer` (debounced writes), `RequestCache` (per-request cache), `s3db-inspect` (CLI for looking at a bucket by hand), `rest::serve` (read-only HTTP browser, behind the `rest` feature; it has no authentication and serves decrypted data, so keep it on loopback).

## Raw primitive

`get_json`/`put_json` read and write one typed object by its key. `get_json_uncached` and `object_exists` ask the store itself, past every cache.

`Backend::list_page(prefix, after, limit)` — a portable, stateless cursor (a key, not an opaque token) that `payload::delete_prefix`/`count_prefix` and everything above builds on. Wire format is MessagePack, always encrypted except `.conf/encryption.json` itself.

## License

MPL-2.0.
