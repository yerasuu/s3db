//! Bytes stored as MessagePack `bin`: serde writes a `Vec<u8>` or an array as a list of
//! numbers, and would take one back.

use anyhow::{Context, Result};
use serde::de::{Error, Visitor};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use sha2::{Digest as _, Sha256};
use std::fmt;

/// Exactly `N` bytes.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub(super) struct Fixed<const N: usize>([u8; N]);

pub(super) type Id = Fixed<16>;
/// A SHA-256.
pub(super) type Digest = Fixed<32>;

impl Id {
    pub(super) fn random() -> Result<Self> {
        let mut bytes = [0; 16];
        getrandom::fill(&mut bytes).context("generating a random id (system RNG)")?;
        Ok(Fixed(bytes))
    }
}

impl<const N: usize> Fixed<N> {
    pub(super) fn bytes(self) -> [u8; N] {
        self.0
    }
}

impl<const N: usize> From<[u8; N]> for Fixed<N> {
    fn from(bytes: [u8; N]) -> Self {
        Fixed(bytes)
    }
}

impl Digest {
    /// What the first record has for the one before it.
    pub(super) const NONE: Self = Fixed([0; 32]);

    pub(super) fn of(bytes: &[u8]) -> Self {
        Fixed(Sha256::digest(bytes).into())
    }
}

/// `object` as it is stored: with its digest behind it, which [`super::forms::before_digest`] checks.
pub(super) fn digested(mut object: Vec<u8>) -> Vec<u8> {
    let digest = Digest::of(&object);
    object.extend(digest.bytes());
    object
}

impl<const N: usize> fmt::Debug for Fixed<N> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.iter().try_for_each(|byte| write!(f, "{byte:02x}"))
    }
}

impl<const N: usize> Serialize for Fixed<N> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_bytes(&self.0)
    }
}

impl<'de, const N: usize> Deserialize<'de> for Fixed<N> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Exactly<const N: usize>;

        impl<const N: usize> Visitor<'_> for Exactly<N> {
            type Value = Fixed<N>;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "{N} bytes")
            }

            fn visit_bytes<E: Error>(self, bytes: &[u8]) -> Result<Fixed<N>, E> {
                let bytes = bytes.try_into().map_err(|_| E::invalid_length(bytes.len(), &self))?;
                Ok(Fixed(bytes))
            }
        }

        deserializer.deserialize_bytes(Exactly)
    }
}

/// Any number of bytes: a row key or a value, so without `Debug`.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Bin(pub(super) Vec<u8>);

impl Serialize for Bin {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_bytes(&self.0)
    }
}

impl<'de> Deserialize<'de> for Bin {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Any;

        impl Visitor<'_> for Any {
            type Value = Bin;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("bytes")
            }

            fn visit_bytes<E: Error>(self, bytes: &[u8]) -> Result<Bin, E> {
                Ok(Bin(bytes.to_vec()))
            }
        }

        deserializer.deserialize_bytes(Any)
    }
}
