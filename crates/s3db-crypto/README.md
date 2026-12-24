# s3db-crypto

The encryption behind [`s3db`](https://crates.io/crates/s3db), usable on its own: XChaCha20Poly1305 or AES-256-GCM with a key derived by Argon2id, optional zstd compression, and a chunked format for files too large to hold in memory. No storage and no network.

```rust
use s3db_crypto::{Cipher, CompressionStrategy, SALT_LEN};

# fn main() -> anyhow::Result<()> {
// Random, generated once and stored next to the data: it isn't secret.
let salt = [7u8; SALT_LEN];
let cipher = Cipher::derive("a long passphrase", &salt)?;

// The first argument is authenticated, not stored: opening under another name fails.
let sealed = cipher.seal("users/ann", b"hello", CompressionStrategy::None)?;
assert_eq!(cipher.open("users/ann", &sealed)?, b"hello");
# Ok(())
# }
```

`EncryptionMode::Disabled` stores plaintext and gives up tamper evidence along with confidentiality.

## Before you use it

- **Passphrases are not normalised.** The UTF-8 bytes given are used, so two Unicode forms of the same text derive
  different keys. Normalise non-ASCII passphrases (NFC or NFKC) before passing them, always the same way.
- **AES-256-GCM is limited to 2^32 seals per key** (random 96-bit nonce). A `Cipher` and its clones refuse to go past
  it, but the count is in memory: every process, restart and newly built `Cipher` starts at zero. Carry the total over
  with `nonces_issued` and `seed_nonces_issued`, or use the default XChaCha20-Poly1305 (192-bit nonce, not counted).
  Each `seal` and each 4 MiB chunk of a stream counts.
- **AES-256-GCM objects need every reader on this version.** v0.7.1 and older refuse what it writes now, which
  authenticates the whole stored nonce. What they wrote still opens, without that check until it is sealed again.
- **Lengths are not hidden.** A `seal`ed value is 41 bytes longer than its plaintext, or than its compressed form, and
  says which algorithm sealed it and whether it was compressed. A stream carries its plaintext length in the clear.

## License

AGPL-3.0-or-later. See `LICENSE`.
