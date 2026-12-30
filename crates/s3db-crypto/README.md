# s3db-crypto

The encryption behind [`s3db`](https://crates.io/crates/s3db), usable on its own: authenticated encryption
(XChaCha20-Poly1305 or AES-256-GCM) with a key derived by Argon2id, optional zstd compression, and a chunked format
for files too large to hold in memory. No storage and no network.

## Is it for you?

Good for:

- Sealing values you store yourself (a database column, a file, a cookie) under one key, each bound to its name, so
  that a ciphertext copied elsewhere doesn't open.
- Encrypting large files with bounded memory.

Not good for:

- **Hashing user passwords** for login: the Argon2id step here derives a key, with fixed parameters.
- Public-key encryption or signatures: there is one symmetric key.
- Interoperating with other tools: the sealed formats are this crate's own.
- Hiding sizes, or detecting that an older sealed value was put back under the same name.
- Storing things: keeping the salt, wrapping keys and rotating them is yours (or `s3db`'s).

It is pre-1.0: a minor release may break the API or the formats.

## Install

```sh
cargo add s3db-crypto@0.8 anyhow
cargo add tokio --features fs,io-util,macros,rt-multi-thread   # for the streaming calls
```

No cargo features. **Rust 1.97** or newer.

## Example

```rust
use s3db_crypto::{Cipher, CompressionStrategy, SALT_LEN};

fn main() -> anyhow::Result<()> {
    // Generate it at random, once, and store it next to the data: it isn't secret. `random_key` is a
    // handy source of random bytes.
    let mut salt = [0u8; SALT_LEN];
    salt.copy_from_slice(&Cipher::random_key()?[..SALT_LEN]);
    let cipher = Cipher::derive("a long passphrase", &salt)?; // Argon2id: 64 MiB, do it once

    // The first argument is authenticated, not stored: opening under another name fails.
    let sealed = cipher.seal("users/ann", b"hello", CompressionStrategy::None)?;
    assert_eq!(cipher.open("users/ann", &sealed)?, b"hello");
    assert!(cipher.open("users/bob", &sealed).is_err());
    Ok(())
}
```

## Main calls

**Getting a `Cipher`.** It is cheap to clone, and its `Debug` output shows no key material.

| Call | Key from |
|---|---|
| `Cipher::derive`, `derive_with` | passphrase and 16-byte salt; `derive_with` picks the algorithm |
| `Cipher::from_key` | 32 bytes used as they are: random (`Cipher::random_key`) or the output of a KDF |
| `Cipher::derive_for` | an `EncryptionMode` read from a config file |
| `Cipher::disabled` | none: stores plaintext, with **no confidentiality and no tamper evidence** |

**Changing passphrases cheaply.** Encrypt your data with a random data key, and seal only that key under the
passphrase:

```rust
use s3db_crypto::{Cipher, CipherAlgorithm, CompressionStrategy, SALT_LEN};

fn wrap(passphrase: &str, salt: &[u8; SALT_LEN]) -> anyhow::Result<(Cipher, Vec<u8>)> {
    let data_key = Cipher::random_key()?;
    let wrapped = Cipher::derive(passphrase, salt)?.seal("data-key", &data_key[..], CompressionStrategy::None)?;
    Ok((Cipher::from_key(&data_key, CipherAlgorithm::default()), wrapped)) // store `wrapped` and `salt`
}
```

**Compression** is per value: `CompressionStrategy::None`, or `CompressionStrategy::auto(threshold_bytes)` for zstd
when it helps. Don't compress secrets together with text an attacker controls if they can see the sizes.

**Rotating keys.** `new.with_retired_keys([&old])` seals with the new key and opens both; `reseal` moves a sealed value
to the new one.

**Large files**, in 4 MiB chunks:

```rust
use s3db_crypto::Cipher;
use std::path::Path;

async fn round_trip(cipher: &Cipher) -> anyhow::Result<()> {
    cipher.seal_stream("backups/db", Path::new("plain.bin"), Path::new("sealed.bin")).await?;
    cipher.open_stream("backups/db", Path::new("sealed.bin"), Path::new("back.bin")).await?;
    Ok(())
}
```

`seal_stream` and `open_stream` replace their destination only once the whole result is there, and leave it as it was
if they fail. Both paths have to be of regular files.
The new file is synced before it takes the destination's name and the directory after, so a power cut leaves the old
file or the whole new one. A file system that can't sync a directory is refused; if the sync after the rename fails, the
new file is there and the error says so.

`open_stream_to` decrypts from any reader to any writer and can emit data before it finds damage further on: only `Ok`
means the whole object was good. `open_stream_verified` checks everything before writing the first byte.

## Security notes

- **Passphrases are not normalised.** The UTF-8 bytes given are used, so two Unicode forms of the same text derive
  different keys. Normalise non-ASCII passphrases (NFC or NFKC) before passing them, always the same way.
- **AES-256-GCM is limited to 2^32 seals per key** (random 96-bit nonce). A `Cipher` and its clones refuse to go past
  it, but the count is in memory: every process, restart and newly built `Cipher` starts at zero. Carry the total over
  with `nonces_issued` and `seed_nonces_issued`, or use the default XChaCha20-Poly1305 (192-bit nonce, not counted).
  Each `seal` and each 4 MiB chunk of a stream counts.
- **AES-256-GCM objects need every reader on 0.8.0 or later.** 0.7.1 and older refuse what is written now, which
  authenticates the whole stored nonce. What they wrote still opens, without that check until it is sealed again.
- **Lengths are not hidden.** A `seal`ed value is 41 bytes longer than its plaintext, or than its compressed form, and
  says which algorithm sealed it and whether it was compressed. A stream carries its plaintext length in the clear.
- The name passed to `seal` stops a value being moved to another name, not an **older value being put back** under the
  same one.

## Links

- [API reference](https://docs.rs/s3db-crypto)
- [Encryption in `s3db`](https://github.com/yerasuu/s3db/blob/v0.8.1/docs/wiki/encryption-and-key-rotation.md)
- [Changelog](https://github.com/yerasuu/s3db/blob/v0.8.1/CHANGELOG.md)
- [Reporting a vulnerability](https://github.com/yerasuu/s3db/blob/v0.8.1/SECURITY.md)

## Licence

[MPL-2.0](https://github.com/yerasuu/s3db/blob/v0.8.1/LICENSE). Versions up to 0.7.1 were published under
AGPL-3.0-or-later.
