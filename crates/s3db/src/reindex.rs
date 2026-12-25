//! What the `reindex` of [`crate::SecondaryIndex`], [`crate::MultiIndex`] and
//! [`crate::ShardedIndex`] share. A backup holds a collection and none of its
//! indexes (see [`crate::backup`]), so after a restore they have to be made again
//! from the entries: until then every lookup misses, and somebody else can claim
//! a value an entry already has.

use crate::backend::Backend;
use crate::cipher::Cipher;
use crate::collection::Collection;
use crate::error::is_corrupt;
use crate::payload::get_json_uncached;
use anyhow::Result;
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
    /// The first that couldn't be read or indexed for being damaged.
    first_damaged: Option<anyhow::Error>,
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
            first_damaged: None,
        }
    }

    /// Goes on past `error` if it is of a damaged object, which no other run gets past
    /// either, so that it doesn't keep the entries after it out of the index.
    ///
    /// # Errors
    ///
    /// Any other `error`, which says nothing of the rest.
    pub(crate) fn go_on_past(&mut self, error: anyhow::Error) -> Result<()> {
        if !is_corrupt(&error) {
            return Err(error);
        }
        tracing::warn!(target: "s3db::reindex", collection = %self.collection.prefix, cause = %crate::redact::cause(error.as_ref()), "couldn't index a damaged entry, going on with the rest");
        self.first_damaged.get_or_insert(error);
        Ok(())
    }

    /// `report`, or the error of the first damaged object: the report has no place for
    /// those, and without them would look complete.
    pub(crate) fn finish(self, report: ReindexReport) -> Result<ReindexReport> {
        self.first_damaged.map_or(Ok(report), Err)
    }

    pub(crate) async fn next<T: DeserializeOwned + Default>(&mut self) -> Result<Option<(String, T)>> {
        loop {
            while let Some(name) = self.names.next() {
                let key = self.collection.key(&name)?;
                match get_json_uncached::<T>(self.backend, &key, self.cipher).await {
                    Ok((entity, Some(_))) => return Ok(Some((name, entity))),
                    Ok((_, None)) => {} // deleted since the listing
                    Err(error) => self.go_on_past(error.context(format!("reindex: couldn't read {key}")))?,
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
