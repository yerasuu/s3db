//! Reading a few bytes anywhere in a large sealed object without the rest of it. The AEADs' own crates only open an
//! object whole, and what this reads is for that reason **not authenticated**.
//!
//! Both algorithms add a stream to the plaintext that can be made from any place on. Where the plaintext's begins is
//! part of each algorithm: what comes before it is used for the tag.

use crate::algorithm::{CipherAlgorithm, NONCE_FIELD_LEN};
use crate::kdf::KEY_LEN;
use aes_gcm::aes::Aes256;
use chacha20::XChaCha20;
use chacha20::cipher::{KeyIvInit, StreamCipher, StreamCipherSeek};
use zeroize::Zeroizing;

/// One block of ChaCha20.
const XCHACHA_PLAINTEXT_AT: u64 = 64;
/// One block of AES, the one that [`gcm_counter`] is for.
const GCM_PLAINTEXT_AT: u64 = 16;

pub(crate) struct KeystreamKey(Zeroizing<[u8; KEY_LEN]>);

impl KeystreamKey {
    pub(crate) fn new(key: &[u8; KEY_LEN]) -> Self {
        KeystreamKey(Zeroizing::new(*key))
    }

    /// The plaintext of `part`, which is `at` bytes into the ciphertext. `None` if nothing sealed is that long.
    pub(crate) fn decrypt(
        &self,
        algorithm: CipherAlgorithm,
        nonce_field: &[u8; NONCE_FIELD_LEN],
        at: u64,
        part: &[u8],
    ) -> Option<Vec<u8>> {
        let key = (&*self.0).into();
        match algorithm {
            CipherAlgorithm::XChaCha20Poly1305 => {
                let stream = XChaCha20::new(key, nonce_field.into());
                add(stream, XCHACHA_PLAINTEXT_AT.checked_add(at)?, part)
            }
            CipherAlgorithm::Aes256Gcm => {
                let stream = ctr::Ctr32BE::<Aes256>::new(key, &gcm_counter(nonce_field).into());
                add(stream, GCM_PLAINTEXT_AT.checked_add(at)?, part)
            }
        }
    }
}

/// The first counter block of GCM: a 96-bit nonce and a one.
fn gcm_counter(nonce_field: &[u8; NONCE_FIELD_LEN]) -> [u8; 16] {
    let nonce_len = CipherAlgorithm::Aes256Gcm.nonce_len();
    let mut counter = [0; 16];
    counter[..nonce_len].copy_from_slice(&nonce_field[..nonce_len]);
    counter[15] = 1;
    counter
}

fn add(mut stream: impl StreamCipher + StreamCipherSeek, at: u64, part: &[u8]) -> Option<Vec<u8>> {
    let mut part = part.to_vec();
    stream.try_seek(at).ok()?;
    stream.try_apply_keystream(&mut part).ok()?;
    Some(part)
}
