//! What a migration of v0.6.3 or older leaves when it dies early: entries in two
//! shapes, and no record.

use crate::backend::Backend;
use crate::cipher::Cipher;
use crate::collection::Collection;
use anyhow::Result;
use serde::de::IgnoredAny;
use std::collections::{BTreeMap, BTreeSet};

/// How many entries those releases went through before they stored a cursor. One
/// more is still in the old shape, whatever happened to these.
const ENTRIES_WITHOUT_CURSOR: usize = 200;

/// The keys, among the first entries of `collection`, of those whose fields aren't
/// the ones of the last: a migration goes through them in this order, so the last
/// is one it hadn't got to.
///
/// Only the names of the fields count. A field that changed its type makes a
/// repeated migration fail to read the entry, while one that changed its name is
/// read as missing and lost. Types also vary without any migration, as in an enum
/// or an `Option`.
pub(super) async fn unlike_the_last(
    backend: &dyn Backend,
    cipher: &Cipher,
    collection: &Collection,
) -> Result<Vec<String>> {
    let (names, _) = collection
        .list_names_page(backend, None, ENTRIES_WITHOUT_CURSOR + 1)
        .await?;
    let mut entries: Vec<(String, BTreeSet<String>)> = Vec::with_capacity(names.len());
    for name in names {
        // Not the name of an entry: another kind of object shares the prefix.
        let Ok(key) = collection.key(&name) else {
            continue;
        };
        let (sealed, etag) = backend.get_uncached(&key).await?;
        if etag.is_none() {
            continue; // gone since it was listed
        }
        // One that can't be opened is for `reencrypt` to report. One that isn't a
        // struct has no fields to compare.
        let Ok(plain) = cipher.open(&key, &sealed) else {
            continue;
        };
        if let Ok(fields) = crate::msgpack::from_slice::<BTreeMap<String, IgnoredAny>>(&plain) {
            entries.push((key, fields.into_keys().collect()));
        }
    }
    let Some((_, last)) = entries.pop() else {
        return Ok(Vec::new());
    };
    entries.retain(|(_, fields)| *fields != last);
    Ok(entries.into_iter().map(|(key, _)| key).collect())
}
