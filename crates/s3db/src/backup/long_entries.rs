//! The value of a live entry whose name leaves no room for the key a backup usually has it
//! at, `<name>.json`: on the `files` engine, with more than 241 bytes after its last `/`.
//! Or can't have that key next to another's, as `a` and `a.json/b` there.
//!
//! It goes where [`crate::record_keys`] has the records of such names, in a record of its
//! own with the name. The value is in it as the bytes it was stored as: it may be anything,
//! and nothing of it may be taken for the name or the format of the record.

use super::create::write_record;
use super::objects::{RestoreCtx, vanished};
use crate::backend::Backend;
use crate::cipher::Cipher;
use crate::collection::Collection;
use crate::payload::{get_record, list_all_keys};
use crate::record_format::RecordFormat;
use crate::record_keys::{Layout, RecordKey, Whose, hashed_prefix, is_named, recorded};
use anyhow::Result;
use serde::de::{Error, Visitor};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::fmt;

#[derive(Serialize, Deserialize)]
struct LongEntry {
    format: RecordFormat,
    name: String,
    value: Stored,
}

/// Bytes that are kept as such: a `Vec<u8>` would be written as a list of numbers.
struct Stored(Vec<u8>);

impl Serialize for Stored {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_bytes(&self.0)
    }
}

impl<'de> Deserialize<'de> for Stored {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Bytes;

        impl Visitor<'_> for Bytes {
            type Value = Stored;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("bytes")
            }

            fn visit_bytes<E: Error>(self, bytes: &[u8]) -> Result<Stored, E> {
                Ok(Stored(bytes.to_vec()))
            }

            fn visit_byte_buf<E: Error>(self, bytes: Vec<u8>) -> Result<Stored, E> {
                Ok(Stored(bytes))
            }
        }

        deserializer.deserialize_byte_buf(Bytes)
    }
}

fn entries_prefix(view: &Collection) -> String {
    format!("{}/", view.prefix)
}

/// Where the backup seen as `view` has all of them.
pub(super) fn long_entries_prefix(view: &Collection) -> String {
    hashed_prefix(&entries_prefix(view))
}

/// The hash of the name of the entry at `key`. `None` if it isn't the key of one of these.
fn name_hash<'a>(view: &Collection, key: &'a str) -> Option<&'a str> {
    match recorded(key, &entries_prefix(view)) {
        Some(Whose::Hash(hash)) => Some(hash),
        Some(Whose::Name(_)) | None => None,
    }
}

pub(super) fn is_long_entry(view: &Collection, key: &str) -> bool {
    name_hash(view, key).is_some()
}

pub(super) async fn list_long_entries(backend: &dyn Backend, view: &Collection) -> Result<Vec<String>> {
    let mut keys = list_all_keys(backend, &long_entries_prefix(view)).await?;
    keys.retain(|key| is_long_entry(view, key));
    Ok(keys)
}

/// Writes `value`, the one of `name` as it was stored, to the backup. Returns the key it
/// is at.
pub(super) async fn write_long_entry(
    dest: (&dyn Backend, &Cipher),
    view: &Collection,
    name: &str,
    value: Vec<u8>,
) -> Result<String> {
    let key = RecordKey::new(&entries_prefix(view), name, Layout::Hashed).key;
    let entry = LongEntry {
        format: RecordFormat::CURRENT,
        name: name.to_string(),
        value: Stored(value),
    };
    write_record(dest, &key, &entry).await?;
    Ok(key)
}

/// The name and the value of the entry that the backup has at `key`. Fails if it isn't the
/// one its key says.
pub(super) async fn read_long_entry(ctx: &RestoreCtx<'_>, key: &str) -> Result<(String, Vec<u8>)> {
    let (LongEntry { name, value, .. }, _) = get_record::<LongEntry>(ctx.backup_backend, key, ctx.backup_cipher)
        .await?
        .ok_or_else(|| vanished(ctx, key))?;
    if !name_hash(ctx.backup_view, key).is_some_and(|hash| is_named(&name, hash)) {
        crate::error::fail!(Corrupt, "{key} is not the entry its key says");
    }
    Ok((name, value.0))
}
