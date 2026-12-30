//! Which of this crate's sealed formats a stored object is in, for the two
//! sweeps that go over a whole bucket knowing nothing but its keys.

use crate::cipher::{Cipher, SealedFormat};
use crate::db::{SST_TAIL_BYTES, is_sst_key, sealed_in_object};
use anyhow::Result;
use std::ops::Range;

/// The length that comes before each block of an SSTable.
const BLOCK_LEN_PREFIX: usize = 4;
/// The footer's length, right behind it. In an SSTable of LSM it is the last thing.
const FOOTER_LEN_SUFFIX: usize = 8;
/// How every release has named the SSTables of a table.
const SSTABLE_SUFFIX: &str = ".sst";

/// The parts of an SSTable, of LSM or of a [`crate::db`], stored at `key` that are sealed on their own,
/// each with its AAD. `None` if `object` isn't laid out as one.
///
/// Only the framing is looked at, as [`crate::lsm::sstable`] documents it.
/// Nothing in it is authenticated, so an object is only an SSTable if its
/// parts open too.
fn sstable_units(key: &str, object: &[u8]) -> Option<Vec<(String, Range<usize>)>> {
    let tail = if is_sst_key(key) {
        SST_TAIL_BYTES
    } else {
        FOOTER_LEN_SUFFIX
    };
    let footer_end = object.len().checked_sub(tail)?;
    let (footer_len, _) = object[footer_end..].split_first_chunk::<FOOTER_LEN_SUFFIX>()?;
    let footer_len = u64::from_le_bytes(*footer_len);
    let blocks_end = footer_end.checked_sub(usize::try_from(footer_len).ok()?)?;
    let mut units = Vec::new();
    let mut at = 0;
    while at < blocks_end {
        let start = at + BLOCK_LEN_PREFIX;
        let len = u32::from_le_bytes(object.get(at..start)?.try_into().ok()?);
        at = start.checked_add(usize::try_from(len).ok()?)?;
        if at > blocks_end {
            return None;
        }
        units.push((format!("{key}#block{}", units.len()), start..at));
    }
    units.push((format!("{key}#footer"), blocks_end..footer_end));
    Some(units)
}

/// The formats of what is stored at `key`, by the bytes that name them and
/// without a key: one for an object or a stream, and one for each part of an
/// SSTable, which is told by its name. None for what no release wrote.
pub(crate) fn formats(key: &str, object: &[u8]) -> Vec<SealedFormat> {
    if !Cipher::is_stream_sealed(object)
        && key.ends_with(SSTABLE_SUFFIX)
        && let Some(units) = sstable_units(key, object)
    {
        return units
            .into_iter()
            .filter_map(|(_aad, range)| Cipher::sealed_format(&object[range]))
            .collect();
    }
    Cipher::sealed_format(object).into_iter().collect()
}

/// Whether this release would write what is stored at `key` in the format it
/// has. True for what [`formats`] can't name, which isn't this crate's to
/// write again.
pub(super) fn in_current_format(key: &str, object: &[u8]) -> bool {
    formats(key, object).iter().all(SealedFormat::is_current)
}

/// Whether `cipher` opens all of the object stored at `key`: a small one, a
/// stream (judged by its first chunk, the rest shares its key), an SSTable, or any
/// other object of a [`crate::db`], which has more than what is sealed.
///
/// What an object expands to doesn't matter here: one that is over the
/// decompression limit can't be read, but it is sealed under a key all the same.
pub(super) async fn opens(cipher: &Cipher, key: &str, object: &[u8]) -> bool {
    if Cipher::is_stream_sealed(object) {
        return cipher.opens_stream_start(key, object).await;
    }
    if let Some((aad, sealed)) = sealed_in_object(key, object) {
        return cipher.authenticates(&aad, sealed);
    }
    cipher.authenticates(key, object)
        || sstable_units(key, object).is_some_and(|units| {
            units
                .into_iter()
                .all(|(aad, range)| cipher.authenticates(&aad, &object[range]))
        })
}

/// [`opens`], but true as soon as one part of an SSTable does.
pub(super) async fn needs(cipher: &Cipher, key: &str, object: &[u8]) -> bool {
    opens(cipher, key, object).await
        || sstable_units(key, object).is_some_and(|units| {
            units
                .into_iter()
                .any(|(aad, range)| cipher.authenticates(&aad, &object[range]))
        })
}

/// The same object sealed under `cipher`'s current key, each part with the AAD
/// it had. `cipher` has to open it, see [`opens`].
///
/// One that is sealed whole, as every entry of a collection is, can be told
/// later to come from the version `etag`, if given: see [`super::reencrypt()`].
pub(super) async fn reseal(cipher: &Cipher, key: &str, object: &[u8], etag: Option<&str>) -> Result<Vec<u8>> {
    if Cipher::is_stream_sealed(object) {
        let mut resealed = Vec::with_capacity(object.len());
        cipher.reseal_stream(key, &mut &*object, &mut resealed).await?;
        return Ok(resealed);
    }
    if cipher.authenticates(key, object) {
        return match etag {
            Some(etag) => cipher.reseal_version(key, object, etag),
            None => cipher.reseal(key, object),
        };
    }
    let units = sstable_units(key, object).ok_or_else(|| {
        crate::error::ErrorKind::Corrupt.tag(anyhow::anyhow!("{key}: not in a format this crate writes"))
    })?;
    // Written over the original so that every offset and length stays true:
    // the block index in the footer and the manifest both record them, and
    // resealing never changes a length.
    let mut resealed = object.to_vec();
    for (aad, range) in units {
        let unit = cipher.reseal(&aad, &object[range.clone()])?;
        anyhow::ensure!(
            unit.len() == range.len(),
            "{key}: {aad} changed its length when sealed again"
        );
        resealed[range].copy_from_slice(&unit);
    }
    Ok(resealed)
}
