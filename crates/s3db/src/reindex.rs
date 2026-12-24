//! What the `reindex` of [`crate::SecondaryIndex`], [`crate::MultiIndex`] and
//! [`crate::ShardedIndex`] share. A backup holds a collection and none of its
//! indexes (see [`crate::backup`]), so after a restore they have to be made again
//! from the entries: until then every lookup misses, and somebody else can claim
//! a value an entry already has.

use crate::backend::Backend;
use crate::cipher::Cipher;
use crate::collection::Collection;
use crate::payload::get_json_uncached;
use anyhow::{Context, Result};
use serde::de::DeserializeOwned;

/// Names listed at a time, so that the whole collection's are never in memory.
const REINDEX_PAGE: usize = 200;

/// What one `reindex` did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct ReindexReport {
    /// Entries of the collection read.
    pub entities: u64,
    /// Index entries in place for them, those that already were included.
    pub indexed: u64,
    /// Unique values left as they were, because the index has them for something
    /// else. Always empty for a [`crate::MultiIndex`].
    pub conflicts: Vec<ReindexConflict>,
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
    names: std::vec::IntoIter<String>,
    after: Option<String>,
    listed_all: bool,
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
        }
    }

    pub(crate) async fn next<T: DeserializeOwned + Default>(&mut self) -> Result<Option<(String, T)>> {
        loop {
            for name in self.names.by_ref() {
                let key = self.collection.key(&name)?;
                let (entity, etag) = get_json_uncached::<T>(self.backend, &key, self.cipher)
                    .await
                    .with_context(|| format!("reindex: couldn't read {key}"))?;
                // `None`: deleted since the listing.
                if etag.is_some() {
                    return Ok(Some((name, entity)));
                }
            }
            if self.listed_all {
                return Ok(None);
            }
            let (names, next) = self
                .collection
                .list_names_page(self.backend, self.after.as_deref(), REINDEX_PAGE)
                .await?;
            self.names = names.into_iter();
            self.listed_all = next.is_none();
            self.after = next;
        }
    }
}
