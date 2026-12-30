//! Looks, on demand, for the entries of a collection that a store such as MinIO leaves out
//! of its listings, see [`crate::nesting`].
//!
//! Such a store shows a hidden object to whoever asks for its key and to nobody else, so
//! they can only be found by name. The names come from the caller and from the records this
//! crate keeps of an entry, which lie elsewhere and may still be listed.

use crate::backend::Backend;
use crate::collection::Collection;
use crate::gathered::Gathered;
use crate::naming::{validate_path, validate_segment};
use crate::nesting::{names_above, prefixes_above};
use anyhow::Result;
use std::collections::BTreeSet;

/// Keys listed at a time.
const PAGE_KEYS: usize = 1000;

/// Where, below the prefix, there are records whose key has the name of an entry or blob.
const RECORDS: [&str; 4] = [".history/", ".parts/", ".created/", ".expiry-at/"];

/// What [`Collection::find_hidden`] found.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
#[must_use = "only this says whether anything was found, and whether that is all there is"]
pub struct HiddenEntriesReport {
    /// Whether the store leaves an object below another one's key out of its listings.
    /// `None` if nobody said so and nothing found shows it.
    pub store_hides: Option<bool>,
    /// Names of entries that are stored and that listings leave out, sorted. There may be
    /// more unless [`Self::is_clean`].
    pub hidden: Vec<String>,
    /// Entries that are listed now and would stop being so, sorted by name.
    pub at_risk: Vec<EntryAtRisk>,
}

impl HiddenEntriesReport {
    /// Whether it is certain that no entry is hidden. Only where the store hides none:
    /// anywhere else, finding nothing doesn't mean that there is nothing.
    pub fn is_clean(&self) -> bool {
        self.store_hides == Some(false)
    }
}

/// An entry that a store which hides nested keys would hide.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct EntryAtRisk {
    pub name: String,
    /// The keys that hide it once there is an object at any of them.
    pub hidden_by: Vec<String>,
}

impl Collection {
    /// Looks for entries that the store leaves out of its listings, as MinIO does with
    /// `par.json/kid` once there is an entry `par`, and for those that it would leave out
    /// if such an entry were created. It writes and deletes nothing.
    ///
    /// **It can't find them all**: the store only shows a hidden entry to whoever knows its
    /// name. It tries `known_names`, which the application may have elsewhere, and those in
    /// the keys of archived versions, creation times, deadlines and blob parts, as far as
    /// these are listed. Hence [`HiddenEntriesReport::is_clean`] is only `true` where the
    /// store hides nothing. [`HiddenEntriesReport::at_risk`] has every entry that is listed.
    ///
    /// `store_hides` is the answer of [`Backend::hides_nested_keys`], which this doesn't ask
    /// for because on `s3` and `r2` that writes and removes objects of its own. With
    /// `Some(false)` there is nothing to look for, and no request is made. With `None` it
    /// looks all the same.
    ///
    /// For the blobs of a [`crate::Blob`], use a collection with its prefix.
    ///
    /// ```
    /// use s3db::{Backend, Collection};
    ///
    /// const NOTES: Collection = Collection::new("notes");
    ///
    /// async fn check(backend: &dyn Backend) -> anyhow::Result<()> {
    ///     let hides = backend.hides_nested_keys().await?;
    ///     let report = NOTES.find_hidden(backend, &["par.json/kid"], Some(hides)).await?;
    ///     for name in &report.hidden {
    ///         println!("{name} is in no listing: store it under another name");
    ///     }
    ///     if !report.is_clean() {
    ///         println!("there may be hidden entries that weren't found");
    ///     }
    ///     Ok(())
    /// }
    /// ```
    ///
    /// # Errors
    ///
    /// [`crate::ErrorKind::InvalidInput`] for a prefix or a name that can't be of any entry.
    /// [`crate::ErrorKind::Refused`] if the names and keys that it has to keep take more memory
    /// than [`Backend::max_list_bytes`]. Any other is of the store. Nothing is known then.
    pub async fn find_hidden(
        &self,
        backend: &dyn Backend,
        known_names: &[&str],
        store_hides: Option<bool>,
    ) -> Result<HiddenEntriesReport> {
        for component in self.prefix.split('/') {
            // Collections may live under `.conf/`.
            validate_segment(component.trim_start_matches('.'), "collection prefix")?;
        }
        let mut suspects = BTreeSet::new();
        for name in known_names {
            validate_path(name, "entity name")?;
            suspects.insert(name.to_string());
        }
        let mut report = HiddenEntriesReport {
            store_hides,
            ..Default::default()
        };
        if report.is_clean() {
            return Ok(report);
        }

        let mut listed = BTreeSet::new();
        let mut gathered = Gathered::new(backend, "the names found in this collection");
        let prefix = format!("{}/", self.prefix);
        let mut found = (&mut listed, &mut suspects);
        if !self.scan(backend, &prefix, &mut found, &mut gathered).await? {
            // An object at the prefix itself hides all that is right below it, but not what
            // is in the directories there when they are asked for.
            for records in RECORDS {
                let below = format!("{prefix}{records}");
                self.scan(backend, &below, &mut found, &mut gathered).await?;
            }
        }
        for name in suspects.difference(&listed) {
            if is_hidden(backend, &self.key(name)?).await? {
                report.hidden.push(name.clone());
            }
        }
        // An object further up hides the whole collection from whoever lists from above.
        let hidden_from_above = match listed.first() {
            Some(first) if self.prefix.contains('/') => is_hidden(backend, &self.key(first)?).await?,
            _ => false,
        };
        if hidden_from_above {
            report.hidden.extend(listed);
            report.hidden.sort();
        } else {
            for name in listed {
                let hidden_by = self.keys_above(&name)?;
                // A name has a key above it for each part that ends as one does, so they can take a
                // hundred times what the name does.
                hidden_by.iter().try_for_each(|key| gathered.take(key))?;
                if !hidden_by.is_empty() {
                    report.at_risk.push(EntryAtRisk { name, hidden_by });
                }
            }
        }
        if !report.hidden.is_empty() {
            report.store_hides = Some(true);
        }
        Ok(report)
    }

    /// Adds the names of the entries under `prefix` to `listed`, and those that the records
    /// there are of to `recorded`. `false` if nothing is listed there.
    async fn scan(
        &self,
        backend: &dyn Backend,
        prefix: &str,
        (listed, recorded): &mut (&mut BTreeSet<String>, &mut BTreeSet<String>),
        gathered: &mut Gathered,
    ) -> Result<bool> {
        let root = format!("{}/", self.prefix);
        let mut any = false;
        let mut after: Option<String> = None;
        loop {
            let page = backend.list_page(prefix, after.as_deref(), PAGE_KEYS).await?;
            any |= !page.entries.is_empty();
            for (key, _size) in &page.entries {
                if let Some(name) = self.name_from_key(key, &root) {
                    // Anybody can store an object under the prefix.
                    if self.key(&name).is_ok_and(|own| own == *key) {
                        gathered.take(&name)?;
                        listed.insert(name);
                    }
                } else if let Some(name) = key.strip_prefix(&root).and_then(recorded_name) {
                    // One version after another is of the same entry.
                    if !recorded.contains(name) {
                        gathered.take(name)?;
                        recorded.insert(name.to_string());
                    }
                }
            }
            match page.next_after {
                Some(next) => after = Some(next),
                None => return Ok(any),
            }
        }
    }

    /// The keys above that of `name` that another entry can have.
    fn keys_above(&self, name: &str) -> Result<Vec<String>> {
        let key = self.key(name)?;
        let base = &key[..key.len() - self.suffix.len() - name.len()];
        let in_name = names_above(name, self.suffix).filter_map(|above| {
            let above_key = format!("{base}{above}");
            // With a hash prefix, the other entry of this collection is mostly elsewhere.
            let is_elsewhere = above
                .strip_suffix(self.suffix)
                .is_some_and(|parent| self.key(parent).map_or(true, |own| own != above_key));
            (!is_elsewhere).then_some(above_key)
        });
        Ok(prefixes_above(&self.prefix, self.suffix)
            .map(str::to_string)
            .chain(in_name)
            .collect())
    }
}

/// The name of the entry or blob that the record at `rest` is of, a key without the prefix
/// of the collection. `None` if it isn't in the key.
fn recorded_name(rest: &str) -> Option<&str> {
    let (directory, below) = rest.split_once('/')?;
    let name = match directory {
        ".history" => below.rsplit_once('/')?.0,
        ".parts" => below.rsplit_once('/')?.0.rsplit_once('/')?.0,
        ".created" | ".expiry-at" => below.strip_suffix(".json")?,
        _ => return None,
    };
    validate_path(name, "entity name").is_ok().then_some(name)
}

/// Whether there is an object at `key` that a listing from above leaves out.
async fn is_hidden(backend: &dyn Backend, key: &str) -> Result<bool> {
    // Again at the end: one deleted before the listing isn't hidden.
    Ok(is_stored(backend, key).await? && !is_listed(backend, key).await? && is_stored(backend, key).await?)
}

/// Unlike [`crate::object_exists`], without a listing first: [`is_hidden`] has its own.
async fn is_stored(backend: &dyn Backend, key: &str) -> Result<bool> {
    Ok(backend.get_uncached(key).await?.1.is_some())
}

/// Whether listings that begin above every object that may hide `key` show it.
async fn is_listed(backend: &dyn Backend, key: &str) -> Result<bool> {
    // Without the `/`: MinIO walks the directory the prefix ends in, and would show what
    // only an object at that directory hides from the rest.
    let top = key.split_once('/').map_or(key, |(top, _)| top);
    // A little before the key, not to go over all there is under `top`.
    let mut before = key.to_string();
    before.pop();
    loop {
        let page = backend.list_page(top, Some(&before), PAGE_KEYS).await?;
        if page.entries.iter().any(|(listed, _)| listed == key) {
            return Ok(true);
        }
        match page.next_after {
            Some(next) if next.as_str() < key => before = next,
            _ => return Ok(false),
        }
    }
}
