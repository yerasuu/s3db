//! What a migration goes over. Once it is on record nothing looks at those objects again, so one that
//! the store left out of a listing would keep the old shape for good.

use super::state_key;
use crate::backend::Backend;
use crate::collection::Collection;
use crate::nesting::{PAGE_KEYS, left_out, list_shown_page};
use anyhow::Result;

/// What the errors and the log call it.
pub(super) const WHAT: &str = "this migration";

/// The names of the entries whose keys come after `after`, a page of them, and the key that the next one
/// begins after. The page may have none and not be the last. Call it once [`state_key`] is stored.
///
/// # Errors
///
/// [`crate::ErrorKind::Refused`] if the store left some out because of an object above them that
/// isn't an entry, or may have.
pub(super) async fn entry_names(
    backend: &dyn Backend,
    collection: &Collection,
    after: Option<&str>,
) -> Result<(Vec<String>, Option<String>)> {
    let directory = format!("{}/", collection.prefix);
    let page = if collection.suffix.contains('.') {
        let records = format!("{directory}.");
        let has_entries = |below: &str| !below.starts_with(&records);
        list_shown_page(backend, &directory, after, WHAT, has_entries).await?
    } else {
        // The object that finds it out there would pass for an entry of this collection. The record of the
        // migration is always in the same directory, and hidden with the rest.
        let page = backend.list_page(&directory, after, PAGE_KEYS).await?;
        if page.next_after.is_none() && !shows_record(backend, collection).await? {
            return Err(left_out(WHAT, &directory));
        }
        page
    };
    let names = page.entries.iter();
    let names = names.filter_map(|(key, _size)| collection.name_from_key(key, &directory));
    Ok((names.collect(), page.next_after))
}

async fn shows_record(backend: &dyn Backend, collection: &Collection) -> Result<bool> {
    if matches!(backend.hides_nested_keys().await, Ok(false)) {
        return Ok(true);
    }
    let record = state_key(collection);
    let listed = backend.list_prefix(&record).await?;
    Ok(listed.iter().any(|(key, _size)| *key == record))
}

/// As [`entry_names`], the keys of the archived versions, without those of their times.
pub(super) async fn archive_keys(
    backend: &dyn Backend,
    collection: &Collection,
    after: Option<&str>,
) -> Result<(Vec<String>, Option<String>)> {
    let directory = format!("{}/.history/", collection.prefix);
    let page = list_shown_page(backend, &directory, after, WHAT, |_| true).await?;
    let keys = page.entries.into_iter().map(|(key, _size)| key);
    // A `.meta.json` companion holds when the version was archived, not a value of the caller's type.
    let archives = keys.filter(|key| key.ends_with(".json") && !key.ends_with(".meta.json"));
    Ok((archives.collect(), page.next_after))
}
