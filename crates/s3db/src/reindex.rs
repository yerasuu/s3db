//! What the `reindex` of [`crate::SecondaryIndex`], [`crate::MultiIndex`] and
//! [`crate::ShardedIndex`] share. A backup holds a collection and none of its
//! indexes (see [`crate::backup`]), so after a restore they have to be made again
//! from the entries: until then every lookup misses, and somebody else can claim
//! a value an entry already has.

use crate::backend::{Backend, ListPage};
use crate::capped::Capped;
use crate::cipher::Cipher;
use crate::collection::Collection;
use crate::error::{UnreadableObject, is_corrupt};
use crate::nesting::{PAGE_KEYS, list_shown_page, warn_if_hidden};
use crate::payload::get_json_uncached;
use anyhow::Result;
use serde::de::DeserializeOwned;

/// What the errors and the log call it.
const WHAT: &str = "this reindex";

/// What one `reindex` did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
#[must_use = "entries that weren't indexed are only reported here"]
pub struct ReindexReport {
    /// Entries of the collection read.
    pub entities: u64,
    /// Index entries in place for them, those that already were included.
    pub indexed: u64,
    /// Unique values left as they were, because the index has them for something
    /// else. Always empty for a [`crate::MultiIndex`].
    pub conflicts: Capped<ReindexConflict>,
    /// Damaged objects that left an entry without its index entry: the entry itself, or
    /// what the index holds in its place. Such a place comes once for each entry that
    /// has it, and the error says which. Repair or delete them and run this again: until
    /// then somebody else can claim a value that one of those entries has.
    ///
    /// With a cipher of another passphrase that is every entry.
    pub unreadable: Capped<UnreadableObject>,
}

/// A unique value an entry has and the index gives to another: either two
/// entries have it, or the index holds a claim nobody released. Resolving `raw`
/// tells which.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ReindexConflict {
    /// The entry left without its index entry.
    pub name: String,
    pub raw: String,
}

impl ReindexReport {
    /// `true` when every entry of the collection has its index entries.
    pub fn is_complete(&self) -> bool {
        self.conflicts.is_empty() && self.unreadable.is_empty()
    }

    /// Counts what became of the claim of `raw` for the entry `name`.
    pub(crate) fn record(&mut self, name: &str, raw: String, held: bool) {
        if held {
            self.indexed += 1;
        } else {
            let name = name.to_string();
            self.conflicts.push(ReindexConflict { name, raw });
        }
    }
}

/// The entries of a collection one after another, read past the caches: one
/// that is out of date would be indexed under a value it no longer has.
pub(crate) struct Entities<'a> {
    backend: &'a dyn Backend,
    cipher: &'a Cipher,
    collection: &'a Collection,
    /// Of one page, so that the whole collection's are never in memory.
    names: std::vec::IntoIter<String>,
    /// The key that the next page begins after.
    after: Option<String>,
    listed_all: bool,
    unreadable: Capped<UnreadableObject>,
}

impl<'a> Entities<'a> {
    pub(crate) fn new(backend: &'a dyn Backend, cipher: &'a Cipher, collection: &'a Collection) -> Self {
        Entities {
            backend,
            cipher,
            collection,
            names: Vec::new().into_iter(),
            after: None,
            listed_all: false,
            unreadable: Capped::default(),
        }
    }

    /// Goes on past `error` if it is of a damaged object, the one at `key`. No other run
    /// gets past it either, and it must not keep the entries after it out of the index.
    /// `key` is only asked then: for a value the index doesn't take it fails, and with an
    /// error that doesn't name the entry.
    ///
    /// # Errors
    ///
    /// Any other `error`, which says nothing of the rest.
    pub(crate) fn go_on_past(&mut self, key: impl FnOnce() -> Result<String>, error: anyhow::Error) -> Result<()> {
        if !is_corrupt(&error) {
            return Err(error);
        }
        tracing::warn!(target: "s3db::reindex", collection = %self.collection.prefix, cause = %crate::redact::cause(error.as_ref()), "couldn't index a damaged entry, going on with the rest");
        self.unreadable.push(UnreadableObject::new(key()?, &error));
        Ok(())
    }

    /// `report` with the damaged objects, without which it would look complete.
    pub(crate) fn finish(self, report: ReindexReport) -> ReindexReport {
        let unreadable = self.unreadable;
        ReindexReport { unreadable, ..report }
    }

    pub(crate) async fn next<T: DeserializeOwned + Default>(&mut self) -> Result<Option<(String, T)>> {
        loop {
            while let Some(name) = self.names.next() {
                let key = self.collection.key(&name)?;
                match get_json_uncached::<T>(self.backend, &key, self.cipher).await {
                    Ok((entity, Some(_))) => return Ok(Some((name, entity))),
                    Ok((_, None)) => {} // deleted since the listing
                    Err(error) => {
                        let error = error.context(format!("reindex: couldn't read {key}"));
                        self.go_on_past(|| Ok(key), error)?;
                    }
                }
            }
            if self.listed_all {
                return Ok(None);
            }
            let directory = format!("{}/", self.collection.prefix);
            let page = self.page(&directory).await?;
            let names = page.entries.iter();
            let names: Vec<String> = names
                .filter_map(|(key, _size)| self.collection.name_from_key(key, &directory))
                .collect();
            self.names = names.into_iter();
            self.listed_all = page.next_after.is_none();
            self.after = page.next_after;
        }
    }

    /// The next page of the collection, whose keys begin with `directory`, or the error that says
    /// that some of it isn't listed.
    async fn page(&self, directory: &str) -> Result<ListPage> {
        let after = self.after.as_deref();
        if after.is_none() {
            warn_if_hidden(self.backend, WHAT).await;
        }
        // The object that finds it out would pass for an entry of any other collection.
        if !self.collection.suffix.contains('.') {
            return self.backend.list_page(directory, after, PAGE_KEYS).await;
        }
        let records = format!("{directory}.");
        let has_entries = |below: &str| !below.starts_with(&records);
        list_shown_page(self.backend, directory, after, WHAT, has_entries).await
    }
}
