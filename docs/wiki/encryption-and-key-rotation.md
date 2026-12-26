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
- Passphrases are **not Unicode-normalised**. Normalise non-ASCII ones yourself, always the same way.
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

**AES-256-GCM limit:** one key must not seal more than 2^32 times. The count is per process and starts at zero; carry
it over with `Cipher::nonces_issued` and `seed_nonces_issued`, adding up all writers, or stay with the default.

Compression is off for entries, blobs and streams; LSM blocks may be compressed.

## What stays visible

Whoever can list or write the bucket still:

- sees object names, prefixes, entry and member names, sizes, times, expiry deadlines and LSM table names;
- sees indexed values under `Segment::Raw` or `Base64`, and value-sharing under `Hashed`
  ([indexes](queries-and-indexes.md#hashed-indexes));
- can delete or hide objects, or put back an older version of one, without detection.

Some bookkeeping keys carry a plain SHA-256 of a name, which anyone who guesses the name can confirm. See the
[bucket layout](bucket-layout.md). Put nothing secret in a name, a prefix or an unhashed index value.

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

Losing a key that something still needs loses that data for good; `forget_key_unchecked` skips every check.

Pinning: `KeyRing::fingerprint` and `open_pinned_keyring`; store the fingerprint again after each `rotate`.
If `rotate`, `forget_key` or `change_passphrase` returns an error it may still have been stored: keep both
passphrases until the bucket has opened with one.

The `Cipher` type is also published alone as the `s3db-crypto` crate.
