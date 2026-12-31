//! Copies of the values that a committed transaction writes over without having
//! expected them, see [`super`].

use crate::backend::Backend;
use crate::cipher::{Cipher, CompressionStrategy};
use crate::error::ErrorKind;
use crate::index_hash::HashedEntry;
use crate::msgpack::from_slice_up_to;
use crate::payload::MAX_DEPTH;
use crate::record_format::RecordFormat;
use crate::store_clock::now_ms;
use anyhow::Result;
use serde::Serialize;
use serde::de::IgnoredAny;
use sha2::{Digest, Sha256};

/// Not below the prefix of the records, where every sweep, an older version's
/// included, would take these for one. Nor with what is set aside: that is still to
/// be written, and this was.
const PREFIX: &str = ".conf/txn-update-replaced";

/// All of the copy but `value`, which [`encode`] puts in place of the nil.
#[derive(Serialize)]
struct Replaced<'a> {
    /// See [`crate::RecordFormat`].
    format: RecordFormat,
    txn_id: &'a str,
    key: &'a str,
    replaced_at_ms: u64,
    /// The whole plaintext, if `value` isn't all of it: the entry of a hashed index
    /// also has its indexed value.
    #[serde(skip_serializing_if = "Option::is_none")]
    raw: Option<&'a [u8]>,
    /// The object as it was stored, if the transaction's cipher doesn't open it.
    #[serde(skip_serializing_if = "Option::is_none")]
    sealed: Option<&'a [u8]>,
    /// Has to stay the last field.
    value: (),
}

/// Where the copy of `stored` goes, a body that was at `key`. A sealed body has a nonce of its
/// own, so this is of that one write, whoever replaced it: a sweep that repeats [`keep`] after
/// a failed write doesn't add another copy, and [`was_kept`] finds it with no more than the body.
fn copy_key(key: &str, stored: &[u8]) -> String {
    let hex = |bytes: &[u8]| -> String { Sha256::digest(bytes).iter().map(|byte| format!("{byte:02x}")).collect() };
    format!("{PREFIX}/{}-{}.json", hex(key.as_bytes()), hex(stored))
}

/// Whether a transaction found `stored` at `key` and kept a copy, which proves that the write
/// of it landed. For whoever sent it and got no answer.
pub(crate) async fn was_kept(backend: &dyn Backend, key: &str, stored: &[u8]) -> Result<bool> {
    Ok(backend.get_uncached(&copy_key(key, stored)).await?.1.is_some())
}

/// Stores a copy of `stored`, the body that the transaction is about to replace at `key`,
/// and returns the key of the copy.
///
/// # Errors
///
/// The copy isn't confirmed, so `key` must not be written.
pub(super) async fn keep(
    backend: &dyn Backend,
    cipher: &Cipher,
    txn_id: &str,
    key: &str,
    stored: &[u8],
) -> Result<String> {
    let copy = copy_key(key, stored);
    let plain = encode(cipher, (txn_id, now_ms(backend).await), key, stored)?;
    let sealed = cipher.seal(&copy, &plain, CompressionStrategy::None)?;
    // Either answer means that it is there: the name is of this key and this body.
    let _ = backend.put_cas(&copy, sealed, None).await?;
    Ok(copy)
}

/// Not through [`crate::payload::encode`]: the copy is larger than the value, which can be
/// as large as that takes, and one that couldn't be kept would hold the transaction up for good.
fn encode(cipher: &Cipher, (txn_id, replaced_at_ms): (&str, u64), key: &str, stored: &[u8]) -> Result<Vec<u8>> {
    let opened = cipher.open(key, stored).ok();
    let entry = opened.as_deref().and_then(|plain| HashedEntry::parse(plain).ok());
    // A level below the limit, since the copy adds one. Anything but exactly one value would
    // take the rest of the copy with it.
    let value = entry
        .filter(|entry| from_slice_up_to::<IgnoredAny>(MAX_DEPTH - 1, entry.stored).is_ok())
        .map(|entry| entry.stored);
    let replaced = Replaced {
        format: RecordFormat::CURRENT,
        txn_id,
        key,
        replaced_at_ms,
        raw: opened.as_deref().filter(|plain| value != Some(*plain)),
        sealed: opened.is_none().then_some(stored),
        value: (),
    };
    let mut plain = rmp_serde::to_vec_named(&replaced)
        .map_err(|error| ErrorKind::InvalidInput.context(error, "serializing the copy of a replaced value"))?;
    if let Some(value) = value {
        // As its bytes are, because no type here holds every value: JSON has no binary and no NaN.
        plain.pop();
        plain.extend_from_slice(value);
    }
    Ok(plain)
}
