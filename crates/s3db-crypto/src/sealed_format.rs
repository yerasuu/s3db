//! What a sealed object says about how it was sealed, without the key: enough
//! to tell which releases can have written it, and whether this one would
//! write it otherwise.

use crate::algorithm::{Scheme, Sealer, unpack_header};
use crate::cipher::NONCE_LEN;

/// What sealed an object, as its header names it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum SealedWith {
    XChaCha20Poly1305,
    /// AES-256-GCM as written up to v0.7.1: the last 12 bytes of the nonce
    /// field aren't authenticated. Still read, no longer written.
    Aes256GcmLooseNonce,
    Aes256Gcm,
    /// [`crate::EncryptionMode::Disabled`].
    Nothing,
}

/// How the sealed bytes are laid out.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum SealedLayout {
    /// [`crate::Cipher::seal`].
    Object,
    /// [`crate::Cipher::seal_stream`] up to v0.6.3: the chunks don't say which
    /// stream they are from. Still read, no longer written.
    UnboundStream,
    /// [`crate::Cipher::seal_stream`] since v0.7.0.
    BoundStream,
}

/// The format of a sealed object. See [`crate::Cipher::sealed_format`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub struct SealedFormat {
    pub sealed_with: SealedWith,
    pub layout: SealedLayout,
}

impl SealedFormat {
    /// Whether this release writes this format. The others it only reads, and
    /// [`crate::Cipher::reseal`] or [`crate::Cipher::reseal_stream`] turn them
    /// into one it writes.
    pub fn is_current(&self) -> bool {
        self.sealed_with != SealedWith::Aes256GcmLooseNonce && self.layout != SealedLayout::UnboundStream
    }

    pub(crate) fn new(sealer: Sealer, layout: SealedLayout) -> Self {
        let sealed_with = match sealer {
            Sealer::Aead(Scheme::XChaCha20Poly1305) => SealedWith::XChaCha20Poly1305,
            Sealer::Aead(Scheme::Aes256GcmLooseField) => SealedWith::Aes256GcmLooseNonce,
            Sealer::Aead(Scheme::Aes256Gcm) => SealedWith::Aes256Gcm,
            Sealer::Plaintext => SealedWith::Nothing,
        };
        SealedFormat { sealed_with, layout }
    }

    /// `None` for what no release wrote: too short, or a code nobody used.
    pub(crate) fn of(sealed: &[u8]) -> Option<Self> {
        if crate::stream::is_stream_sealed(sealed) {
            return crate::stream::format_of(sealed);
        }
        let (code, _compression) = unpack_header(*sealed.get(NONCE_LEN)?);
        Some(Self::new(Sealer::from_code(code).ok()?, SealedLayout::Object))
    }
}
