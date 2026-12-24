//! The nonce of [`crate::Cipher::reseal_version`]: computed instead of random,
//! so that whoever holds the key can tell later what an object replaced.
//!
//! What must never happen is one nonce sealing two different messages under one
//! key. The nonce is a PRF of everything the AEAD is given (its associated data,
//! which includes the header, and its message) and of the version replaced, so
//! the same nonce means the same input, and that seals to the very same bytes.
//! Different inputs collide as often as random nonces of that length do, which is
//! why these count against the same budget. AES-256-GCM also authenticates the
//! half of the result that it doesn't use as nonce, which adds no new input: it
//! comes from the same ones.

use crate::algorithm::NONCE_FIELD_LEN;
use crate::kdf::KEY_LEN;
use hmac::digest::FixedOutput;
use hmac::{Hmac, KeyInit, Mac};
use sha2::Sha256;
use zeroize::Zeroizing;

const MAC_LEN: usize = 32;

/// Separates this key from the AEADs', which take the data key as it is. Fixed
/// for good, like the encoding in [`ResealNonceKey::nonce_field`]: changing
/// either makes the objects already resealed unrecognisable.
const KEY_LABEL: &[u8] = b"s3db-crypto/reseal-nonce-key/v1";

pub(crate) struct ResealNonceKey(Zeroizing<[u8; MAC_LEN]>);

impl ResealNonceKey {
    pub(crate) fn new(data_key: &[u8; KEY_LEN]) -> Self {
        ResealNonceKey(mac(data_key, |mac| mac.update(KEY_LABEL)))
    }

    /// `bound_aad` and `payload` have to be exactly what the AEAD is given, but
    /// for what it adds from the result itself.
    ///
    /// Each part goes after its length, or moving bytes from one to the next
    /// would give the same nonce to another message.
    pub(crate) fn nonce_field(&self, bound_aad: &[u8], version: &str, payload: &[u8]) -> [u8; NONCE_FIELD_LEN] {
        let tag = mac(&self.0, |mac| {
            for part in [bound_aad, version.as_bytes(), payload] {
                mac.update(&(part.len() as u64).to_le_bytes());
                mac.update(part);
            }
        });
        let mut nonce_field = [0u8; NONCE_FIELD_LEN];
        nonce_field.copy_from_slice(&tag[..NONCE_FIELD_LEN]);
        nonce_field
    }
}

fn mac(key: &[u8; MAC_LEN], feed: impl FnOnce(&mut Hmac<Sha256>)) -> Zeroizing<[u8; MAC_LEN]> {
    let mut mac = Hmac::<Sha256>::new_from_slice(key).expect("HMAC takes a key of any length");
    feed(&mut mac);
    let mut tag = Zeroizing::new([0u8; MAC_LEN]);
    // Straight into the wiped buffer: one of these is a key.
    mac.finalize_into((&mut *tag).into());
    tag
}
