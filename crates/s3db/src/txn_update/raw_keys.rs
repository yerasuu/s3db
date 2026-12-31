//! Refuses the ops that would replace the entry of a [`Collection`] knowing nothing but its key.
//!
//! Such an op archives nothing, so a write that got no answer can't find out that its value was stored before, and
//! [`Collection::update`] makes its change twice.
//!
//! A key doesn't tell whether it is that of an entry: a [`crate::Singleton`] can have any, also one below the prefix of a
//! collection. The record of when an entry was created does: only a collection that keeps history writes one, and it
//! outlives the entry. It names the entry by its prefix and its name, and not its key, so it only settles this for a
//! collection with the usual layout, `<prefix>/<name>.json`. A key that would take a hash prefix or another suffix to be
//! that of the entry may as well be an object of the application next to it, and is let through.

use super::UpdateOp;
use crate::backend::{Backend, is_permanent};
use crate::collection::Collection;
use crate::error::is_corrupt;
use crate::naming::validate_path;
use crate::nesting::ENTRY_SUFFIX;
use anyhow::Result;
use futures::StreamExt;
use std::pin::pin;

const CONCURRENT_READS: usize = 8;

impl UpdateOp {
    /// Whether it replaces what is at a key of which nothing else is known.
    fn replaces_raw_key(&self) -> bool {
        self.expected_etag.is_some() && self.entry().is_none() && self.built_for.as_deref() != Some(self.key.as_str())
    }
}

/// The prefix and the name of every entry that has `key` in a collection with the usual layout. More than one, since
/// both may have a `/`.
fn usual_entries(key: &str) -> impl Iterator<Item = (&str, &str)> {
    let path = key.strip_suffix(ENTRY_SUFFIX).unwrap_or_default();
    path.match_indices('/')
        .map(|(end, _)| (&path[..end], &path[end + 1..]))
        .filter(|(prefix, name)| !prefix.is_empty() && validate_path(name, "entity name").is_ok())
}

async fn was_created(backend: &dyn Backend, prefix: &str, name: &str) -> Result<bool> {
    let collection = Collection::new_owned(prefix.to_string());
    match collection.find_creation(backend, name).await {
        Ok(found) => Ok(found.etag.is_some()),
        // Whoever only uses keys of its own may have no access to it, or the store no room for it. That says nothing
        // of the key, and asking again wouldn't either.
        Err(error) if is_permanent(&error) || is_corrupt(&error) => Ok(false),
        Err(error) => Err(error),
    }
}

/// # Errors
///
/// [`crate::ErrorKind::InvalidInput`] if one of `ops` replaces an entry without its history. Any other is of the store.
pub(super) async fn ensure_none_of_a_collection(backend: &dyn Backend, ops: &[UpdateOp]) -> Result<()> {
    let raw = ops.iter().filter(|op| op.replaces_raw_key());
    let checks: Vec<_> = raw
        .flat_map(|op| usual_entries(&op.key))
        .map(|(prefix, name)| async move { anyhow::Ok((prefix, name, was_created(backend, prefix, name).await?)) })
        .collect();
    let mut checked = pin!(futures::stream::iter(checks).buffer_unordered(CONCURRENT_READS));
    while let Some(entry) = checked.next().await {
        let (prefix, name, was_created) = entry?;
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
