//! Refuses the ops that would replace the entry of a [`Collection`] knowing nothing but its key.
//!
//! Such an op archives nothing, so a write that got no answer can't find out that its value was stored before, and
//! [`Collection::update`] makes its change twice.
//!
//! A key doesn't tell whether it is that of an entry: a [`crate::Singleton`] can have any, also one below the prefix of a
//! collection. The record of when an entry was created does: only a collection that keeps history writes one, it
//! outlives the entry, and it says where that is (see [`crate::creation_times::EntryKeys`]). But it is itself stored by
//! the prefix and the name, so it is looked for under all those that the key can be made of.

use super::UpdateOp;
use crate::backend::{Backend, is_permanent};
use crate::cipher::Cipher;
use crate::collection::{Collection, CreatedAt};
use crate::error::is_corrupt;
use crate::naming::validate_path;
use crate::nesting::ENTRY_SUFFIX;
use crate::record_format::decode_readable;
use anyhow::Result;
use futures::StreamExt;
use std::pin::pin;

const CONCURRENT_READS: usize = 8;

/// How many entries with an unusual layout are looked for per key. There are as many as the square of the parts it has:
/// thousands for one of the greatest length, which may come from a peer. One with twenty `/` has fewer than this.
const MAX_UNUSUAL: usize = 256;

impl UpdateOp {
    /// Whether it replaces what is at a key of which nothing else is known.
    fn replaces_raw_key(&self) -> bool {
        self.expected_etag.is_some() && self.entry().is_none() && self.built_for.as_deref() != Some(self.key.as_str())
    }
}

/// The prefix and the name of an entry.
type Place<'a> = (&'a str, &'a str);

fn is_place((prefix, name): Place<'_>) -> bool {
    !prefix.is_empty() && validate_path(name, "entity name").is_ok()
}

/// Every entry that has `key` in a collection with the usual layout. More than one, since both the prefix and the name
/// may have a `/`.
fn usual_entries(key: &str) -> impl Iterator<Item = Place<'_>> {
    let path = key.strip_suffix(ENTRY_SUFFIX).unwrap_or_default();
    path.match_indices('/')
        .map(|(end, _)| (&path[..end], &path[end + 1..]))
        .filter(|place| is_place(*place))
}

/// Every entry that has `key` in a collection with a hash prefix, or with a suffix that is another one than the usual.
/// That is empty here or begins with a `.` or a `/`: any end of the key can be one, and trying them all takes a read each.
fn unusual_entries(key: &str) -> impl Iterator<Item = Place<'_>> {
    key.match_indices('/').flat_map(move |(end, _)| {
        let (prefix, rest) = (&key[..end], &key[end + 1..]);
        let flat = names_beginning(rest).filter(move |name| rest[name.len()..] != *ENTRY_SUFFIX);
        let below_hash = rest.split_once('/').filter(|(bucket, _)| is_bucket(bucket));
        let hashed = below_hash.into_iter().flat_map(|(_, rest)| names_beginning(rest));
        flat.chain(hashed)
            .map(move |name| (prefix, name))
            .filter(|place| is_place(*place))
    })
}

fn names_beginning(rest: &str) -> impl Iterator<Item = &str> {
    let ends = rest.match_indices(['.', '/']).map(|(end, _)| end).chain([rest.len()]);
    ends.map(|end| &rest[..end])
}

/// Whether [`Collection::key`] can have written it as a hash prefix, `{:04x}` of a `u32`.
fn is_bucket(part: &str) -> bool {
    let is_padded = part.len() == 4 || (part.len() > 4 && part.len() <= 8 && !part.starts_with('0'));
    is_padded && part.bytes().all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

/// Whether there is a record of the creation of that entry at `key`.
async fn was_created(backend: &dyn Backend, cipher: &Cipher, key: &str, (prefix, name): Place<'_>) -> Result<bool> {
    let collection = Collection::new_owned(prefix.to_string());
    let found = match collection.find_creation(backend, name).await {
        Ok(found) => found,
        // Whoever only uses keys of its own may have no access to it, or the store no room for it. That says nothing
        // of the key, and asking again wouldn't either.
        Err(error) if is_permanent(&error) || is_corrupt(&error) => return Ok(false),
        Err(error) => return Err(error),
    };
    if found.etag.is_none() {
        return Ok(false);
    }
    // One that can't be read is there all the same, for an entry that has most likely the usual key.
    let record = cipher.open(&found.at.key, &found.sealed).ok();
    let record = record.and_then(|plain| decode_readable::<CreatedAt>(&found.at.key, &plain).ok().flatten());
    Ok(record.unwrap_or_default().keys.has(key, &collection.usual_key(name)))
}

/// # Errors
///
/// [`crate::ErrorKind::InvalidInput`] if one of `ops` replaces an entry without its history. Any other is of the store.
pub(super) async fn ensure_none_of_a_collection(
    backend: &dyn Backend,
    cipher: &Cipher,
    ops: &[UpdateOp],
) -> Result<()> {
    let raw = ops.iter().filter(|op| op.replaces_raw_key());
    let places = raw.flat_map(|op| {
        let places = usual_entries(&op.key).chain(unusual_entries(&op.key).take(MAX_UNUSUAL));
        places.map(|place| (op.key.as_str(), place))
    });
    let checks: Vec<_> = places
        .map(|(key, place)| async move { anyhow::Ok((place, was_created(backend, cipher, key, place).await?)) })
        .collect();
    let mut checked = pin!(futures::stream::iter(checks).buffer_unordered(CONCURRENT_READS));
    while let Some(entry) = checked.next().await {
        let ((prefix, name), was_created) = entry?;
        if was_created {
            crate::error::fail!(
                InvalidInput,
                "run_update: an UpdateOp::update has the key of an entry, {name:?} of the collection {prefix:?} \
                 (there is a record of its creation), and would keep no history of what it replaces, so nothing was \
                 written: build the op with Collection::put_op"
            );
        }
    }
    Ok(())
}
