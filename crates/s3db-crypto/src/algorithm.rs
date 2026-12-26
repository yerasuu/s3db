//! Which AEAD a sealed object was sealed with, and the one-byte header that
//! records it. Isolated from [`crate::Cipher`] so adding an algorithm is a
//! variant plus a match arm here, and from [`crate::kdf`] so the key
//! material stays the same 32 bytes whichever algorithm consumes it.

use crate::kdf::KEY_LEN;
use aes_gcm::Aes256Gcm;
use anyhow::{Result, bail};
use chacha20poly1305::XChaCha20Poly1305;
use chacha20poly1305::aead::{Aead, KeyInit, Payload};
use std::borrow::Cow;

/// Bytes reserved for the nonce in both on-disk formats, sized for the
/// longest nonce any supported algorithm uses. An algorithm with a shorter
/// nonce (AES-256-GCM's 96 bits) takes the first [`CipherAlgorithm::nonce_len`]
/// bytes; what happens to the rest is up to the `Scheme`.
///
/// Fixed rather than per-algorithm because the header byte that says *which*
/// algorithm sealed an object sits immediately after this field: a
/// variable-length nonce would mean having to know the algorithm to find the
/// byte that tells you the algorithm. The cost is 12 more bytes per
/// AES-sealed object.
pub(crate) const NONCE_FIELD_LEN: usize = 24;

/// The AEAD used to seal an object. Every variant takes the same 32-byte
/// key from `crate::kdf`, so the algorithm is a per-object property, not a
/// property of the passphrase or the bucket — one bucket can hold objects
/// sealed by different algorithms at once, which is what lets the default be
/// rotated without re-sealing everything up front.
///
/// What an object records is the `Scheme`, since one algorithm can have been
/// used in more than one way.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum CipherAlgorithm {
    /// 24-byte nonce (vs. 12 for plain ChaCha20Poly1305). With random nonces
    /// (not a counter) the extra 12 bytes matter: at this object volume, a
    /// 96-bit nonce collision is no longer astronomically unlikely, a
    /// 192-bit one still is.
    #[default]
    XChaCha20Poly1305,
    /// For callers that need AES specifically (a hardware-acceleration or
    /// compliance requirement). Its 96-bit nonce is why random nonces are a
    /// real consideration here: the birthday bound is reachable at high
    /// object counts under a single key, so prefer the default unless
    /// something external forces this one.
    ///
    /// A [`crate::Cipher`] refuses to seal past 2^32 objects under one key,
    /// but counts them in memory, per process: the count starts again at zero
    /// on restart unless [`crate::Cipher::seed_nonces_issued`] restores it.
    Aes256Gcm,
}

impl CipherAlgorithm {
    /// Every variant, in declaration order. A [`crate::Cipher`] builds one
    /// keyed instance per entry up front so it can open an object sealed by
    /// any of them, not just the one it seals with — adding an algorithm
    /// means adding it here too, or nothing will ever be able to read what
    /// it seals.
    pub(crate) const ALL: [CipherAlgorithm; 2] = [CipherAlgorithm::XChaCha20Poly1305, CipherAlgorithm::Aes256Gcm];

    pub(crate) const fn nonce_len(self) -> usize {
        match self {
            CipherAlgorithm::XChaCha20Poly1305 => 24,
            CipherAlgorithm::Aes256Gcm => 12,
        }
    }

    /// Position in [`Self::ALL`], so that looking up the instance that can
    /// open a given object is a direct array index rather than a search.
    pub(crate) const fn index(self) -> usize {
        self as usize
    }
}

/// A [`CipherAlgorithm`] and what it is made to authenticate: what an object's
/// header names.
///
/// Wire codes are permanent: a new scheme gets the next free code, and an
/// existing one is never renumbered or removed, or every object already
/// sealed under it becomes unreadable.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Scheme {
    XChaCha20Poly1305,
    /// The nonce field's last 12 bytes are neither used nor authenticated, so
    /// whoever controls the storage can change them unnoticed. Written up to
    /// v0.7.1 and only ever read since.
    Aes256GcmLooseField,
    /// The whole nonce field is authenticated.
    Aes256Gcm,
}

impl Scheme {
    /// The one `algorithm` seals with.
    pub(crate) const fn of(algorithm: CipherAlgorithm) -> Self {
        match algorithm {
            CipherAlgorithm::XChaCha20Poly1305 => Scheme::XChaCha20Poly1305,
            CipherAlgorithm::Aes256Gcm => Scheme::Aes256Gcm,
        }
    }

    pub(crate) const fn algorithm(self) -> CipherAlgorithm {
        match self {
            Scheme::XChaCha20Poly1305 => CipherAlgorithm::XChaCha20Poly1305,
            Scheme::Aes256GcmLooseField | Scheme::Aes256Gcm => CipherAlgorithm::Aes256Gcm,
        }
    }

    /// The permanent wire code, stored in the header's high nibble.
    pub(crate) const fn code(self) -> u8 {
        match self {
            Scheme::XChaCha20Poly1305 => 0x0,
            Scheme::Aes256GcmLooseField => 0x1,
            Scheme::Aes256Gcm => 0x2,
        }
    }

    /// How much of the nonce field, from its start, can't be changed without
    /// the object failing to open.
    pub(crate) const fn authenticated_nonce_len(self) -> usize {
        match self {
            Scheme::Aes256GcmLooseField => self.algorithm().nonce_len(),
            Scheme::XChaCha20Poly1305 | Scheme::Aes256Gcm => NONCE_FIELD_LEN,
        }
    }

    /// The associated data the AEAD is given for `aad`: with
    /// [`Self::Aes256Gcm`], followed by the bytes of the nonce field that the
    /// algorithm leaves out and by the scheme's code.
    ///
    /// Both AES schemes share a key, so what one authenticates must never be
    /// what the other does for some other `aad`, or an object could be
    /// relabelled. The last byte rules that out: under the older one it is a
    /// header (`0x10` and up) or the last digit of a chunk's index.
    pub(crate) fn associated_data<'a>(self, aad: &'a [u8], nonce_field: &[u8; NONCE_FIELD_LEN]) -> Cow<'a, [u8]> {
        match self {
            Scheme::XChaCha20Poly1305 | Scheme::Aes256GcmLooseField => Cow::Borrowed(aad),
            Scheme::Aes256Gcm => {
                let unused = &nonce_field[self.algorithm().nonce_len()..];
                Cow::Owned([aad, unused, &[self.code()]].concat())
            }
        }
    }
}

/// Splits [`crate::Cipher::seal`]'s header byte into `(algorithm code,
/// compression code)`. The algorithm lives in the high nibble specifically
/// so that every object sealed before this byte carried an algorithm at all
/// reads back as `0x0` — [`Scheme::XChaCha20Poly1305`], which is
/// exactly what sealed them.
pub(crate) const fn unpack_header(header: u8) -> (u8, u8) {
    (header >> 4, header & 0x0F)
}

/// Inverse of [`unpack_header`]. Panics in debug if `compression` doesn't
/// fit a nibble; the compression codes are crate-internal constants, so a
/// value that wide is a bug here, not bad input.
pub(crate) const fn pack_header(algorithm_code: u8, compression: u8) -> u8 {
    debug_assert!(compression <= 0x0F, "compression code must fit one nibble");
    (algorithm_code << 4) | (compression & 0x0F)
}

/// A keyed AEAD instance, one variant per [`CipherAlgorithm`]. Kept
/// crate-private: callers pick an algorithm, never an instance.
#[derive(Clone)]
pub(crate) enum Keyed {
    XChaCha20Poly1305(Box<XChaCha20Poly1305>),
    Aes256Gcm(Box<Aes256Gcm>),
}

impl Keyed {
    pub(crate) fn new(algorithm: CipherAlgorithm, key: &[u8; KEY_LEN]) -> Self {
        match algorithm {
            CipherAlgorithm::XChaCha20Poly1305 => {
                Keyed::XChaCha20Poly1305(Box::new(XChaCha20Poly1305::new(key.into())))
            }
            CipherAlgorithm::Aes256Gcm => Keyed::Aes256Gcm(Box::new(Aes256Gcm::new(key.into()))),
        }
    }

    pub(crate) const fn algorithm(&self) -> CipherAlgorithm {
        match self {
            Keyed::XChaCha20Poly1305(_) => CipherAlgorithm::XChaCha20Poly1305,
            Keyed::Aes256Gcm(_) => CipherAlgorithm::Aes256Gcm,
        }
    }

    /// Encrypts with the first [`CipherAlgorithm::nonce_len`] bytes of
    /// `nonce_field`. Infallible in practice: the only documented failure is
    /// a plaintext past the algorithm's theoretical size limit (hundreds of
    /// GiB for XChaCha, 64 GiB for AES-GCM), which neither the small-object
    /// path (bounded by the caller's own object-size guard) nor the stream
    /// path (bounded by one chunk) can reach.
    pub(crate) fn encrypt(&self, nonce_field: &[u8; NONCE_FIELD_LEN], msg: &[u8], aad: &[u8]) -> Vec<u8> {
        let payload = Payload { msg, aad };
        let nonce = &nonce_field[..self.algorithm().nonce_len()];
        match self {
            Keyed::XChaCha20Poly1305(c) => c
                .encrypt(nonce.try_into().expect("nonce_len matches this algorithm"), payload)
                .expect("XChaCha20Poly1305::encrypt never fails at these sizes"),
            Keyed::Aes256Gcm(c) => c
                .encrypt(nonce.try_into().expect("nonce_len matches this algorithm"), payload)
                .expect("Aes256Gcm::encrypt never fails at these sizes"),
        }
    }

    /// Reverses [`Self::encrypt`]. A single opaque error on purpose — a
    /// caller (and anything watching it) must not be able to tell a wrong
    /// key from a wrong AAD from tampered bytes.
    pub(crate) fn decrypt(&self, nonce_field: &[u8; NONCE_FIELD_LEN], msg: &[u8], aad: &[u8]) -> Option<Vec<u8>> {
        let payload = Payload { msg, aad };
        let nonce = &nonce_field[..self.algorithm().nonce_len()];
        match self {
            Keyed::XChaCha20Poly1305(c) => c.decrypt(nonce.try_into().ok()?, payload).ok(),
            Keyed::Aes256Gcm(c) => c.decrypt(nonce.try_into().ok()?, payload).ok(),
        }
    }
}

/// Header nibble for an object that isn't encrypted at all
/// ([`EncryptionMode::Disabled`]). Deliberately at the top of the range
/// rather than the next free code, so adding algorithms one at a time can
/// never walk into it.
pub(crate) const UNENCRYPTED_CODE: u8 = 0xF;

/// Every supported AEAD's tag length. Both are 128-bit; a future algorithm
/// with a different tag would have to make this per-[`Sealer`] instead —
/// [`crate::stream`]'s size accounting is the only thing that reads it.
pub(crate) const TAG_LEN: usize = 16;

/// What actually sealed an object: an AEAD, or nothing at all. The
/// unencrypted case is deliberately *not* a [`CipherAlgorithm`] variant —
/// callers pick an algorithm, and "no encryption" must never be reachable by
/// picking one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Sealer {
    Aead(Scheme),
    Plaintext,
}

impl Sealer {
    pub(crate) const fn code(self) -> u8 {
        match self {
            Sealer::Aead(scheme) => scheme.code(),
            Sealer::Plaintext => UNENCRYPTED_CODE,
        }
    }

    /// Rejects an object whose header names something this build doesn't
    /// know — a forward-compatibility guard, not an authentication one: an
    /// object sealed by a newer version must fail loudly here rather than be
    /// misread as one of the algorithms that does exist.
    pub(crate) fn from_code(code: u8) -> Result<Self> {
        match code {
            0x0 => Ok(Sealer::Aead(Scheme::XChaCha20Poly1305)),
            0x1 => Ok(Sealer::Aead(Scheme::Aes256GcmLooseField)),
            0x2 => Ok(Sealer::Aead(Scheme::Aes256Gcm)),
            UNENCRYPTED_CODE => Ok(Sealer::Plaintext),
            other => bail!("invalid ciphertext (unknown cipher algorithm {other:#x})"),
        }
    }

    /// Bytes of authentication tag this sealer appends. Zero for
    /// [`Sealer::Plaintext`] — which is the whole point of the mode, and why
    /// nothing sealed that way can detect tampering.
    pub(crate) const fn tag_len(self) -> usize {
        match self {
            Sealer::Aead(_) => TAG_LEN,
            Sealer::Plaintext => 0,
        }
    }
}

/// Whether a [`crate::Cipher`] encrypts at all, and with what. `Enabled` is
/// the default: turning encryption off takes an explicit `Disabled`, never
/// an omission.
/// Loadable straight from a config file: `mode = "enabled"` (with an optional
/// `algorithm`) or `mode = "disabled"`. Deliberately tagged rather than a bare
/// bool, because "off" has to be spelled out — see [`Self::Disabled`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case", from = "EncryptionModeKeys")]
#[non_exhaustive]
pub enum EncryptionMode {
    /// Built with [`EncryptionMode::enabled`], so that a later release can add a
    /// field without breaking the callers.
    #[non_exhaustive]
    Enabled { algorithm: CipherAlgorithm },
    /// No AEAD, no key derivation, no passphrase required — objects are
    /// stored as-is, marked unencrypted in their header so a reader never
    /// has to guess. Nothing sealed this way is confidential *or*
    /// tamper-evident: with no tag, a storage provider can rewrite content
    /// undetectably. Only for a caller that genuinely doesn't want
    /// encryption-at-rest, not as a performance knob.
    Disabled,
}

/// What [`EncryptionMode`] is read through: serde lets a unit variant of a
/// tagged enum carry any key, and only a struct variant refuses them.
#[derive(serde::Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case", deny_unknown_fields)]
enum EncryptionModeKeys {
    Enabled {
        #[serde(default)]
        algorithm: CipherAlgorithm,
    },
    Disabled {},
}

impl From<EncryptionModeKeys> for EncryptionMode {
    fn from(keys: EncryptionModeKeys) -> Self {
        match keys {
            EncryptionModeKeys::Enabled { algorithm } => EncryptionMode::Enabled { algorithm },
            EncryptionModeKeys::Disabled {} => EncryptionMode::Disabled,
        }
    }
}

impl Default for EncryptionMode {
    fn default() -> Self {
        EncryptionMode::enabled(CipherAlgorithm::default())
    }
}

impl EncryptionMode {
    /// An [`EncryptionMode::Enabled`] that seals with `algorithm`.
    pub const fn enabled(algorithm: CipherAlgorithm) -> Self {
        EncryptionMode::Enabled { algorithm }
    }
}

#[cfg(test)]
#[path = "../tests/unit/algorithm.rs"]
mod tests;
