//! What an application pins to know that a bucket is still the one it set up.

use crate::cipher::KEY_LEN;
use anyhow::Result;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::fmt;
use std::str::FromStr;

const FINGERPRINT_LEN: usize = 32;
/// Keep these a hash's first input, so that neither can be mistaken for the
/// other or for a hash made elsewhere. Changing one breaks every stored pin.
const KEY_DOMAIN: &[u8] = b"s3db data key digest v1\0";
const BUCKET_DOMAIN: &[u8] = b"s3db bucket fingerprint v1\0";

/// Identifies a bucket by the id in its encryption config and the data key its
/// objects are sealed under.
///
/// Nothing stored in a bucket can show that it is the right one: whoever hosts
/// two buckets under one passphrase can serve either as the other, config
/// included, and everything in it authenticates. Only something kept elsewhere
/// tells them apart. Store this value where whoever hosts the bucket can't
/// change it (as text, through `Display` and `FromStr` or `serde`), and open
/// the bucket with [`crate::bootstrap::open_pinned_cipher`] or
/// [`crate::key_rotation::open_pinned_keyring`], which refuse any other.
///
/// It isn't a secret: it reveals nothing about the key.
///
/// It stays the same when the passphrase changes, and changes when the key is
/// rotated.
#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct BucketFingerprint([u8; FINGERPRINT_LEN]);

impl BucketFingerprint {
    /// `bucket_id` is `None` for a config written before buckets had one. The
    /// data key is random, so it still tells such a bucket from any other.
    pub(crate) fn new(bucket_id: Option<&str>, key: &KeyDigest) -> Self {
        // The digest goes first because its length is fixed: the id is then
        // whatever follows, with no other way to split the input.
        let hash = Sha256::new().chain_update(BUCKET_DOMAIN).chain_update(key.0);
        let hash = match bucket_id {
            Some(id) => hash.chain_update([1]).chain_update(id),
            None => hash.chain_update([0]),
        };
        BucketFingerprint(hash.finalize().into())
    }

    /// Refuses a bucket other than the pinned one.
    pub(crate) fn ensure_pinned(&self, pinned: &BucketFingerprint) -> Result<()> {
        if self != pinned {
            crate::error::fail!(
                Config,
                "this is not the pinned bucket: its fingerprint is {self}, and {pinned} was expected. Either \
                 another bucket under the same passphrase (or an old copy of this one's encryption config) is \
                 being served in its place, or its key was rotated after pinning it. Pin the new fingerprint \
                 only if you know it was rotated."
            );
        }
        Ok(())
    }
}

impl fmt::Display for BucketFingerprint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.iter().try_for_each(|byte| write!(f, "{byte:02x}"))
    }
}

impl fmt::Debug for BucketFingerprint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "BucketFingerprint({self})")
    }
}

impl FromStr for BucketFingerprint {
    type Err = anyhow::Error;

    fn from_str(text: &str) -> Result<Self> {
        // Checked first because `from_str_radix` also takes a leading `+`.
        if text.len() != FINGERPRINT_LEN * 2 || !text.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            crate::error::fail!(
                InvalidInput,
                "a bucket fingerprint is {} hexadecimal digits",
                FINGERPRINT_LEN * 2
            );
        }
        let mut bytes = [0u8; FINGERPRINT_LEN];
        for (byte, pair) in bytes.iter_mut().zip(text.as_bytes().as_chunks::<2>().0) {
            *byte = u8::from_str_radix(std::str::from_utf8(pair)?, 16)?;
        }
        Ok(BucketFingerprint(bytes))
    }
}

impl TryFrom<String> for BucketFingerprint {
    type Error = anyhow::Error;

    fn try_from(text: String) -> Result<Self> {
        text.parse()
    }
}

impl From<BucketFingerprint> for String {
    fn from(fingerprint: BucketFingerprint) -> Self {
        fingerprint.to_string()
    }
}

/// Stands for a data key in a fingerprint, so that the key itself doesn't have
/// to outlive the function that unwrapped it.
pub(crate) struct KeyDigest([u8; 32]);

impl KeyDigest {
    pub(crate) fn of(data_key: &[u8; KEY_LEN]) -> Self {
        let hash = Sha256::new().chain_update(KEY_DOMAIN).chain_update(data_key);
        KeyDigest(hash.finalize().into())
    }
}
