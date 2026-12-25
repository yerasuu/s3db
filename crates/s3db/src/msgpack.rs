//! Decoding of stored MessagePack.
//!
//! `rmp_serde::from_slice` stops at the end of the first value and says nothing
//! of what follows it. A single flipped bit can shorten a value and still leave
//! a valid one (`0x91` to `0x90` turns a list of one into an empty list), and
//! the bytes left over are then the only sign of it. So everything read back
//! from storage is decoded here.

use rmp_serde::Deserializer;
use rmp_serde::decode::Error;
use serde::de::{DeserializeOwned, Error as _};

/// `rmp_serde`'s own default.
const DEFAULT_MAX_DEPTH: usize = 1024;

/// `rmp_serde::from_slice`, except that `bytes` has to hold one value and
/// nothing else, and an error doesn't quote it.
pub(crate) fn from_slice<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, Error> {
    from_slice_up_to(DEFAULT_MAX_DEPTH, bytes)
}

/// [`from_slice`] for a value that may nest `max_depth` arrays or maps.
pub(crate) fn from_slice_up_to<T: DeserializeOwned>(max_depth: usize, bytes: &[u8]) -> Result<T, Error> {
    let mut rest = bytes;
    // Not `from_read_ref`: that one doesn't tell how far it read.
    let mut decoder = Deserializer::new(&mut rest);
    decoder.set_max_depth(max_depth);
    let value = T::deserialize(&mut decoder).map_err(|e| crate::decode_error::msgpack(e, bytes))?;
    drop(decoder);
    if !rest.is_empty() {
        return Err(Error::custom(format_args!(
            "{} of {} bytes are left over after the value: it is damaged",
            rest.len(),
            bytes.len()
        )));
    }
    Ok(value)
}
