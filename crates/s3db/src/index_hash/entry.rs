//! What a hashed index entry holds: what the caller stored, and the value it is
//! of, which its name doesn't tell.
//!
//! ```text
//! 0xc1 0x02 <length of the value, u32 big-endian> <value> <zeros> <stored>
//! ```
//!
//! All of it is the plaintext of one sealed object, so the value is under the
//! same key as the rest, bound to the entry's own name, and moves with it when
//! [`crate::key_rotation::reencrypt`] writes the entry again. Without the value a
//! rehash would have to ask the application for every one: see
//! [`super::rehash`].
//!
//! The zeros take the value to a multiple of [`VALUE_BLOCK`] bytes, because the
//! size of an object is listed next to its name, and would tell how long the value
//! is.
//!
//! MessagePack never uses `0xc1`, so an entry without a value (one of an index
//! that isn't hashed, or a hashed one written before entries had it, or directly
//! at its key) is told apart by its first byte, and is just what was stored.

use crate::payload::MAX_OBJECT_BYTES;
use anyhow::Result;

/// First byte of what an index keeps that is not just what the caller stored.
pub(crate) const MARK: u8 = 0xc1;
/// Follows [`MARK`] in an entry that a rebalance of a [`crate::ShardedIndex`] moved. Then come the
/// [`ORIGIN_LEN`] bytes of what it was made from, which only that index looks at, and the entry as it
/// was. Part of the stored layout.
pub(crate) const COPY: u8 = 1;
pub(crate) const ORIGIN_LEN: usize = 32;
/// Follows [`MARK`] in an entry with its value. `crate::sharded_index` has its
/// own for a reservation.
const WITH_VALUE: u8 = 2;
const HEADER_LEN: usize = 6;
/// Values of up to this many bytes all take the same space.
pub const VALUE_BLOCK: usize = 256;

/// The two parts of an index entry.
#[derive(Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct HashedEntry<'a> {
    /// The indexed value: the bytes of a `&str`, or
    /// [`IndexKey::key_bytes`](crate::IndexKey::key_bytes) of a typed key. `None`
    /// if the entry doesn't have it.
    pub indexed: Option<&'a [u8]>,
    /// What the caller stored, in MessagePack.
    pub stored: &'a [u8],
}

// Manual, because a derived one would print the value, which is what a hashed
// index hides.
impl std::fmt::Debug for HashedEntry<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HashedEntry")
            .field("has_value", &self.indexed.is_some())
            .field("stored_len", &self.stored.len())
            .finish()
    }
}

impl<'a> HashedEntry<'a> {
    /// Takes apart what [`crate::Cipher::open`] gave for an entry, as for one that a
    /// report names by its key. [`crate::get_json`] does it on its own.
    ///
    /// # Errors
    ///
    /// [`crate::ErrorKind::Corrupt`] when it says that it has its value and doesn't,
    /// and for what a rebalance of a [`crate::ShardedIndex`] puts where it is about to
    /// move an entry.
    pub fn parse(plain: &'a [u8]) -> Result<Self> {
        let plain = split_copy(plain)?.map_or(plain, |(_origin, entry)| entry);
        let Some(marked) = plain.strip_prefix(&[MARK]) else {
            return Ok(HashedEntry {
                indexed: None,
                stored: plain,
            });
        };
        let rest = marked.strip_prefix(&[WITH_VALUE]);
        let parts = rest.and_then(<[u8]>::split_first_chunk).and_then(|(len, rest)| {
            let len = usize::try_from(u32::from_be_bytes(*len)).ok().filter(|len| *len > 0)?;
            let (padded, stored) = rest.split_at_checked(len.checked_next_multiple_of(VALUE_BLOCK)?)?;
            Some((padded.get(..len)?, stored))
        });
        let Some((indexed, stored)) = parts else {
            crate::error::fail!(Corrupt, "an index entry doesn't hold the value it says it has");
        };
        Ok(HashedEntry {
            indexed: Some(indexed),
            stored,
        })
    }

    pub(crate) fn seal_form(indexed: &[u8], stored: &[u8]) -> Result<Vec<u8>> {
        // The name takes a value of any length, but an entry is held in memory.
        let len = u32::try_from(indexed.len())
            .ok()
            .filter(|_| (1..=MAX_OBJECT_BYTES).contains(&indexed.len()));
        let Some(len) = len else {
            crate::error::fail!(
                InvalidInput,
                "a hashed index takes values of 1 to {MAX_OBJECT_BYTES} bytes, this one has {}",
                indexed.len()
            );
        };
        let padded = indexed.len().next_multiple_of(VALUE_BLOCK);
        let mut plain = Vec::with_capacity(HEADER_LEN + padded + stored.len());
        plain.extend([MARK, WITH_VALUE]);
        plain.extend(len.to_be_bytes());
        plain.extend(indexed);
        plain.resize(HEADER_LEN + padded, 0);
        plain.extend(stored);
        Ok(plain)
    }
}

/// The origin and the entry of a [`COPY`], `None` if `plain` isn't one.
pub(crate) fn split_copy(plain: &[u8]) -> Result<Option<(&[u8], &[u8])>> {
    let Some(copy) = plain.strip_prefix(&[MARK, COPY]) else {
        return Ok(None);
    };
    let Some(parts) = copy.split_at_checked(ORIGIN_LEN) else {
        crate::error::fail!(Corrupt, "a moved index entry is cut short");
    };
    Ok(Some(parts))
}
