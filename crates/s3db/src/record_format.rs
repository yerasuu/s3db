//! The format number of this crate's own records in a bucket: transaction
//! records, locks, tombstones, cursors, leases and markers. Never of a caller's
//! values, whose shape is theirs.
//!
//! A record stores it as `format`. One written by v0.7.x or older has no such
//! field, which reads as format 0. A later version that changes what a record
//! means stores a higher number, and this one then refuses the record instead of
//! reading the fields it knows and writing it back without the rest.

use crate::cipher::Cipher;
use anyhow::Result;
use serde::de::{DeserializeOwned, Error as _};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

/// What this version writes, and the highest it reads.
const CURRENT: u32 = 1;

/// The `format` field of a stored record.
///
/// It holds nothing: writing a record always stores the format of the version
/// writing it, and reading one fails if a later version stored it, leaving the
/// record as it is. Build a record with [`RecordFormat::CURRENT`] or
/// `..Default::default()`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RecordFormat {
    // Keeps room for the number that was read, should a version need it.
    _private: (),
}

impl RecordFormat {
    pub const CURRENT: RecordFormat = RecordFormat { _private: () };
}

impl Serialize for RecordFormat {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_u32(CURRENT)
    }
}

impl<'de> Deserialize<'de> for RecordFormat {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let stored = u32::deserialize(deserializer)?;
        if stored > CURRENT {
            return Err(D::Error::custom(newer(stored)));
        }
        Ok(RecordFormat::CURRENT)
    }
}

fn newer(stored: u32) -> String {
    format!(
        "record in format {stored}, written by a newer version of s3db: this one reads up to {CURRENT}. \
         Upgrade to use it; it was left as it is"
    )
}

/// Only the field every record has in common.
#[derive(Serialize, Deserialize)]
struct Stored {
    #[serde(default)]
    format: u32,
}

/// Decodes the record at `key` for a caller that copes with one it can't read:
/// `None` for a damaged one.
///
/// # Errors
///
/// [`crate::ErrorKind::Config`] for one a later version wrote, which isn't damage. Taking it for that would have the
/// caller replace or step over a record that means something.
pub(crate) fn decode_readable<T: DeserializeOwned>(key: &str, plain: &[u8]) -> Result<Option<T>> {
    if let Ok(record) = crate::msgpack::from_slice::<T>(plain) {
        return Ok(Some(record));
    }
    ensure_known(key, plain)?;
    Ok(None)
}

/// [`decode_readable`] of a sealed record, for a caller that reports why it can't be read: the inner error is that
/// reason. It quotes the key, so it only reaches a log through [`crate::redact::cause`].
///
/// # Errors
///
/// As [`decode_readable`].
pub(crate) fn open_readable<T: DeserializeOwned>(key: &str, sealed: &[u8], cipher: &Cipher) -> Result<Result<T>> {
    let plain = match cipher.open(key, sealed) {
        Ok(plain) => plain,
        Err(error) => return Ok(Err(error.context(format!("couldn't open {key}")))),
    };
    match crate::msgpack::from_slice::<T>(&plain) {
        Ok(record) => Ok(Ok(record)),
        Err(error) => {
            ensure_known(key, &plain)?;
            Ok(Err(anyhow::Error::from(error).context(format!("{key} is invalid"))))
        }
    }
}

/// Whether `T`, which `plain` couldn't be decoded as, is a record that a later version
/// wrote.
///
/// `T` itself is asked, with the number alone: it may be a caller's type, whose `format`
/// means whatever they want, and `plain` may be damaged in some other field as well.
pub(crate) fn is_newer_record<T: DeserializeOwned>(plain: &[u8]) -> bool {
    let Ok(stored) = crate::msgpack::from_slice::<Stored>(plain) else {
        return false;
    };
    if stored.format <= CURRENT {
        return false;
    }
    // The decoder as it is: the wrapper drops the words of the refusal, which is all that
    // is looked at here, and `alone` holds nothing but the number.
    let refusal = rmp_serde::to_vec_named(&stored).map(|alone| rmp_serde::from_slice::<T>(&alone).err());
    matches!(refusal, Ok(Some(refusal)) if refusal.to_string().contains(&newer(stored.format)))
}

/// Fails if a later version wrote the record `plain`. For one that is decoded
/// into something other than its own type, which would not refuse it.
pub(crate) fn ensure_known(key: &str, plain: &[u8]) -> Result<()> {
    match crate::msgpack::from_slice::<Stored>(plain) {
        Ok(Stored { format }) if format > CURRENT => crate::error::fail!(Config, "{key}: {}", newer(format)),
        // Whatever else is wrong with it is for the caller's own decoding.
        Ok(_) | Err(_) => Ok(()),
    }
}
