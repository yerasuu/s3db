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

## License

AGPL-3.0-or-later. See `LICENSE`.
