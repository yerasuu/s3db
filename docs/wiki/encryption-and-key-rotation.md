# Encryption and key rotation

[Wiki index](README.md)

Object bodies are sealed with XChaCha20-Poly1305 (default) or AES-256-GCM, bound to their key. The data key is random
and wrapped under a key derived from the passphrase with Argon2id. Its salt and the wrapped key are in
`.conf/encryption.json`. **Back that object up: without it nothing can be decrypted.**

## Opening a bucket

```rust
use s3db::bootstrap::{
    bucket_fingerprint, change_passphrase, get_or_create_cipher, open_cipher, open_pinned_cipher,
};
use s3db::CipherAlgorithm;

get_or_create_cipher(b, "first passphrase").await?;              // first run only
let pin = bucket_fingerprint(b, "first passphrase").await?;      // store it outside the bucket
let cipher = open_pinned_cipher(b, CipherAlgorithm::default(), "first passphrase", &pin).await?;

change_passphrase(b, "first passphrase", "second passphrase").await?; // no object is re-encrypted
let cipher = open_cipher(b, "second passphrase").await?;          // never creates a bucket
```

- `get_or_create_cipher` initializes an empty bucket. If someone empties yours, it silently starts a new one. Use
  `open_cipher` or `open_pinned_cipher` afterwards.
- Use a different passphrase per bucket and pin it: with one passphrase for two buckets, the host can swap them
  undetected.
- `change_passphrase` doesn't revoke a leaked passphrase: an old copy of `.conf/encryption.json` still unwraps the
  same data key. Use key rotation for that.
- Passphrases are **not Unicode-normalised**: see [passphrases](#passphrases).
- The fingerprint isn't secret and survives `change_passphrase`.
- A pin doesn't detect older versions of individual objects being served.
- A bucket that already has objects is refused unless you pass `BootstrapPolicy::AllowNonEmptyBucket` to
  `get_or_create_cipher_with_policy`.

## Modes and algorithms

```rust
use s3db::{CipherAlgorithm, EncryptionMode, bootstrap::get_or_create_cipher_for};

let mode = EncryptionMode::enabled(CipherAlgorithm::Aes256Gcm); // or EncryptionMode::Disabled
let cipher = get_or_create_cipher_for(b, mode, "second passphrase").await?;
```

`Disabled` stores plaintext with no tamper detection. It can't be turned on later in place; copy into a new bucket, as
the `bootstrap` rustdoc describes. Each object records its algorithm, so a bucket can hold both.

**AES-256-GCM has a limit on seals per key**: see [the nonce limit](#aes-256-gcm-nonce-limit).

The `bootstrap` and `cipher` rustdoc describe the framing, and how the algorithm can change without re-sealing
everything.

Compression is off for entries, blobs and streams; LSM blocks may be compressed.

## Passphrases

A passphrase is used as the UTF-8 bytes given: nothing is trimmed and **no Unicode normalisation** is applied. Text with
non-ASCII characters can be written in more than one way that looks the same (`é` as one code point, or as `e` and a
combining accent), and those derive different keys, so a passphrase typed on another system may not open the bucket.
Normalise it, to NFC or NFKC, before every call that takes one, always the same way. For a bucket already created, the
bytes used then are the passphrase. To move to the normalised form, call `bootstrap::change_passphrase` with the old
bytes as the current passphrase. With a keyring, `rotate` to the normalised one; the old bytes stay needed, as the
retired key's passphrase, until `reencrypt` and `forget_key` have removed that key.

## AES-256-GCM nonce limit

This only concerns AES-256-GCM. Its 96-bit nonce is random, so one key must not seal more than **2^32** (4,294,967,296)
times; the default XChaCha20-Poly1305 has a 192-bit nonce and no limit is applied to it. A `Cipher` refuses to seal past
2^32, but the count lives in memory: its clones share it, while every process, every restart and every `Cipher` built
anew (another `get_or_create_cipher` or `KeyRing`) starts at zero. N writers can therefore seal N times as much under
the same data key without any of them noticing. Every seal counts, among them each write attempt, the two that
archiving a replaced value takes, each 4 MiB chunk of a
stream and each LSM log record.

To bound the total, persist `Cipher::nonces_issued` and restore it with `Cipher::seed_nonces_issued` before sealing
anything, adding up all writers. Otherwise, if you can't estimate that the total stays far below the limit, use the
default algorithm. `change_passphrase` keeps the data key, so it does not reset the total; a new data key does.

## What stays visible

Values are encrypted and authenticated. The storage provider, or anyone who can access the bucket, still:

- **sees** object names, prefixes, entry and member names, indexed values, sizes, timestamps, expiry deadlines and LSM
  table names;
- can **delete** objects, hide them from listings, or put back an **older version** of one, without being detected;
- can **empty the bucket**, which `get_or_create_cipher` then initializes again as a new one, with no error.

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
`Segment::Hashed` keeps the values out of the names: see [hashed indexes](queries-and-indexes.md#hashed-indexes) for
what it still leaves visible. The formats of the keys are in the [bucket layout](bucket-layout.md).

Sizes are close to exact, but for hashed index entries. Entries, index values and blob parts are not compressed: a
sealed object is the length of its MessagePack form plus 41 bytes. LSM blocks may be compressed, and an SSTable shows
how many blocks it has and how long each is; row keys and values are sealed. Each sealed object also says in the clear
which algorithm sealed it and whether it was compressed. `.conf/encryption.json` is not encrypted: salts, wrapped keys
and, for a keyring, key ids and when each was retired. The provider also sees every request, so it knows which objects
are read and written, and when.

Put nothing secret in a name, a prefix, a member, or an index value that isn't hashed.

## Key rotation

A bucket with rotation is a **keyring** bucket, chosen when it is created. It is not interchangeable with a
`bootstrap` one (`change_passphrase` refuses it), and always uses XChaCha20-Poly1305.

```rust
use s3db::key_rotation::{forget_key, get_or_create_keyring, reencrypt, rotate, scan_key_usage};
use std::collections::HashMap;

let mut ring = get_or_create_keyring(b, "old passphrase", &HashMap::new()).await?;
let old_id = ring.active_key_id().to_string();
let cipher = ring.cipher()?; // pass this to everything else

rotate(b, &mut ring, "new passphrase").await?;

// Every process reloads the ring, giving the retired passphrases by key id.
let retired = HashMap::from([(old_id.clone(), "old passphrase".to_string())]);
let ring = get_or_create_keyring(b, "new passphrase", &retired).await?;

let report = reencrypt(b, &ring, 64 * 1024 * 1024).await?; // last argument: largest object to rewrite
assert!(report.is_complete(), "{report:?}");
let usage = scan_key_usage(b, &ring, &old_id, "").await?;
assert!(usage.is_unused());
forget_key(b, &ring, &old_id).await?;
```

The steps, in order:

1. `rotate`.
2. Every process loads the ring again and takes a new `ring.cipher()`.
3. Flush every LSM table and let every [spool](cache-and-spool.md#write-spool) drain: they hold data on local disk
   under the old key.
4. `reencrypt`, again until `is_complete()`, once from every machine that has a spool (pass the backend that
   `build_resilient_backend` returned).
5. `forget_key`. It refuses while an object, a queued or set-aside write, or an unreadable spool file may still need
   the key. On MinIO it always refuses, because its listings can leave out an entry that needs the key: see
   [MinIO and RustFS](configuration-and-backends.md#minio-and-rustfs-through-s3).

**A bucket with a database of the new engine (`s3db::db`) can't finish a rotation yet.** Each record of its log has the
digest of the one before, so sealing one again in place would break it. `reencrypt` fails with `ErrorKind::Refused`,
naming the root of the database, before changing any object, those of the rest of the bucket included. `compat::check`
reports the database as a blocker (`NewEngineDatabase`), and `compat::apply` rewrites nothing. All of them
take for one what is left of such a database, and an object `<something>/FORMAT` that no key opens, since it may be of
one. After a `rotate`, keep the retired passphrase: `forget_key` refuses while anything there needs it, and names the
database. Don't call `forget_key_unchecked` then: the database would be lost for good. On MinIO, see
[how to drop a key](configuration-and-backends.md#minio-and-rustfs-through-s3) there.

More on the spool and on failures:

- `reencrypt` and `forget_key` look at the writes the spool of the backend you pass has set aside; their reports count
  the ones still queued, and `forget_key` refuses while there are any. It also refuses while a file of that spool can't
  be looked into, because another process has it open or it changed less than a minute ago (`unseen_files` in the
  reports): stop the processes that share the directory first. Other spools' local files aren't covered.
- The lists of both reports, and of `CounterReport`, are `Capped`: the first 1000 and the exact number of the others
  (`omitted()`). `is_complete()`, `is_unused()` and `is_clean()` count them all.
- If you wrap the stack in a `Backend` of your own, forward `Backend::as_spool` in it, or that spool goes unnoticed.
- A log of an LSM table that no longer opens can be read with `Table::read_log`; do it before `forget_key` drops the
  key it was written under.
- A `rotate`, `forget_key` or `change_passphrase` that returns an error is never applied later.

Losing a key that something still needs loses that data for good; `forget_key_unchecked` skips every check.

Pinning: `KeyRing::fingerprint` and `open_pinned_keyring`; store the fingerprint again after each `rotate`.
If `rotate`, `forget_key` or `change_passphrase` returns an error it may still have been stored: keep both
passphrases until the bucket has opened with one.

The `Cipher` type is also published alone as the `s3db-crypto` crate.
